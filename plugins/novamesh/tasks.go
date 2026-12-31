package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

type TaskFile struct {
	Video
	State            string
	Target           string `json:",omitempty"`
	Receipt, Problem string `json:",omitempty"`
	Checked          time.Time
}
type Work struct {
	Receipt, Problem                   string `json:",omitempty"`
	ID, Name, Peer, Dir, Label, Digest string
	QueueScope, Quality                string `json:",omitempty"`
	Files                              []TaskFile
	Held                               []Video `json:",omitempty"`
	Uncertain                          bool    `json:",omitempty"`
	Resume                             bool    `json:",omitempty"`
	Checking                           bool    `json:",omitempty"`
}
type Job struct {
	Key, State, Message string
	Created, Updated    time.Time
	Works               []Work
	Resuming            bool `json:",omitempty"`
}

func (j Job) Active() bool          { return j.State == "排队中" || j.State == "执行中" }
func (j Job) CanRetry() bool        { return j.State == "已停止" || j.State == "待核对" }
func (w Work) unresolved() bool     { return w.QueueScope != "" && len(w.Files) == 0 }
func (w Work) matches(f Video) bool { return w.Quality == "" || quality(f.Name) == w.Quality }
func (w Work) Remaining() bool {
	if w.unresolved() || len(w.Held) > 0 {
		return true
	}
	return slices.ContainsFunc(w.Files, func(f TaskFile) bool { return f.State != "已核验" })
}

func (j Job) Preparing() bool { return slices.ContainsFunc(j.Works, Work.unresolved) }
func (w *Work) failed(err error) error {
	w.Problem = err.Error()
	return fmt.Errorf("《%s》 · %w", w.Name, err)
}
func (w Work) Status(parent string) string {
	if w.Receipt != "" {
		return w.Receipt
	}
	if slices.ContainsFunc(w.Files, func(f TaskFile) bool { return f.State == "未确认" }) {
		return "待核对"
	}
	if w.Uncertain || strings.Contains(w.Problem, "多个候选或编号冲突") || len(w.Held) > 0 && w.Problem == "" && (len(w.Files) == 0 || !slices.ContainsFunc(w.Files, func(f TaskFile) bool { return f.State != "已核验" })) {
		if len(w.Files) > 0 && !w.Uncertain {
			return "部分待定"
		}
		return "待定"
	}
	if w.Problem != "" {
		return "待核对"
	}
	if parent == "已入库" || parent == "已识别作品" {
		return parent
	}
	if len(w.Files) == 0 {
		if parent == "执行中" {
			if w.Checking {
				return "核对清单中"
			}
			return "排队中"
		}
		if parent == "排队中" {
			return parent
		}
		return "未读取清单"
	}
	for _, f := range w.Files {
		switch f.State {
		case "已核验":
			continue
		case "未执行":
			if parent == "执行中" || parent == "排队中" {
				return "等待执行"
			}
		}
		return f.State
	}
	return "待入库"
}
func (w Work) Progress() string { return Job{Works: []Work{w}}.Progress() }
func (j Job) Progress() string {
	total, done := 0, 0
	for _, w := range j.Works {
		for _, f := range w.Files {
			total++
			if f.State == "已核验" {
				done++
			}
		}
	}
	return fmt.Sprintf("%d / %d", done, total)
}

type taskStore struct {
	revision      uint64
	mu            sync.Mutex
	db            *sql.DB
	list          map[string]Job
	queue         []Job
	working       bool
	cancel        context.CancelFunc
	current       string
	paused        chan struct{}
	timer         *time.Timer
	deadline      time.Time
	remainingTime time.Duration
}

func (s *taskStore) open(file string) error {
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		return err
	}
	f, e := os.OpenFile(file, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	f.Close()
	db, e := sql.Open("sqlite", file)
	if e != nil {
		return e
	}
	db.SetMaxOpenConns(1)
	s.db = db
	if _, e = db.Exec("CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, body BLOB NOT NULL)"); e != nil {
		return e
	}
	if _, e = db.Exec(`CREATE TABLE IF NOT EXISTS verification_usage (
		file TEXT PRIMARY KEY, used INTEGER NOT NULL, ticket TEXT NOT NULL, expires INTEGER NOT NULL
	)`); e != nil {
		db.Close()
		return e
	}
	rows, e := db.Query("SELECT body FROM tasks")
	if e != nil {
		return e
	}
	defer rows.Close()
	s.list = map[string]Job{}
	for rows.Next() {
		var raw []byte
		var j Job
		if rows.Scan(&raw) != nil || json.Unmarshal(raw, &j) != nil || j.Key == "" {
			return errors.New("任务记录损坏")
		}
		s.list[j.Key] = j
	}
	if e = rows.Err(); e != nil {
		return e
	}
	rows.Close()
	for _, j := range s.list {
		if j.Active() {
			j.State = "待核对"
			j.Message = "执行期间服务重启，请先检查 CD2。不会自动重试。"
			markUncertain(&j)
			if e = s.save(j); e != nil {
				return e
			}
		}
	}
	return nil
}
func markUncertain(j *Job) {
	for _, w := range j.Works {
		for i := range w.Files {
			f := &w.Files[i]
			if f.State == "尝试秒传" || f.State == "核验中" {
				f.State = "未确认"
			}
		}
	}
}

// Persist first and publish an immutable copy. Only the worker mutates its private job.
func (s *taskStore) save(j Job) error {
	j.Updated = time.Now()
	return s.persist(j)
}

// A selection may create several jobs. A single SQLite statement commits
// all of them before any become visible to the worker or the task page.
func (s *taskStore) persist(jobs ...Job) error {
	snapshots := make([]Job, len(jobs))
	args := make([]any, 0, 2*len(jobs))
	for i, j := range jobs {
		raw, err := json.Marshal(j)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &snapshots[i]); err != nil {
			return err
		}
		args = append(args, j.Key, raw)
	}
	if s.db != nil {
		stmt := "INSERT OR REPLACE INTO tasks(id,body) VALUES(?,?)" + strings.Repeat(",(?,?)", len(jobs)-1)
		if _, err := s.db.Exec(stmt, args...); err != nil {
			return errors.New("任务记录写入失败，已停止，请检查 CD2")
		}
	}
	if s.list == nil {
		s.list = map[string]Job{}
	}
	for _, snap := range snapshots {
		s.list[snap.Key] = snap
	}
	s.revision++
	return nil
}
func (s *taskStore) update(j Job) error { s.mu.Lock(); defer s.mu.Unlock(); return s.save(j) }
func (w Work) pending(j Job) bool {
	return w.Receipt == "" && (j.Active() || j.State == "待入库" || j.CanRetry() && len(w.Files) > 0 && !w.Remaining())
}
func (s *taskStore) wait(ctx context.Context) error {
	for {
		s.mu.Lock()
		ch := s.paused
		s.mu.Unlock()
		if ch == nil {
			return ctx.Err()
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
func (n *node) startWorkerLocked() {
	s := &n.tasks
	if !s.working && s.paused == nil && len(s.queue) > 0 {
		s.working = true
		n.launch(n.work)
	}
}
func (s *taskStore) pending() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for _, j := range s.list {
		for _, w := range j.Works {
			if w.pending(j) {
				out[w.ID] = j.Key
			}
		}
	}
	return out
}
func (s *taskStore) reconcile(l Library) { s.reconcileScan(l, true) }

func (s *taskStore) reconcileScan(l Library, indexEpisodes bool) {
	s.reconcileArrivals(l, indexEpisodes, nil)
}
func (s *taskStore) reconcileArrivals(l Library, indexEpisodes bool, arrivals map[string][]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.list {
		if (j.State != "待入库" && !j.CanRetry()) || (arrivals == nil && !l.Updated.After(j.Updated)) {
			continue
		}
		if arrivals != nil && !slices.ContainsFunc(j.Works, func(w Work) bool { _, ok := arrivals[w.ID]; return ok && w.Receipt == "" }) {
			continue
		}
		found, titlesOnly, changed := true, false, false
		j.Works = slices.Clone(j.Works)
		for i := range j.Works {
			w := &j.Works[i]
			if j.CanRetry() && len(w.Files) == 0 {
				found = false
				continue
			}
			if w.Receipt != "" {
				titlesOnly = titlesOnly || w.Receipt == "已识别作品"
				continue
			}
			extra, arrived := arrivals[w.ID]
			if !arrived && (l.Titles[w.ID].ID == "" || !l.Updated.After(j.Updated)) {
				found = false
				continue
			}
			complete := !j.CanRetry() || !w.Remaining()
			status := "已入库"
			if strings.HasPrefix(w.ID, "tv/") {
				w.Files = slices.Clone(w.Files)
				for k := range w.Files {
					f := &w.Files[k]
					ep := episodeOf(f.Name)
					if ep == 0 || f.Receipt != "" || (j.CanRetry() && f.State != "已核验") {
						continue
					}
					if !indexEpisodes {
						titlesOnly = true
						status = "已识别作品"
						continue
					}
					if _, ok := slices.BinarySearch(l.Episodes[w.ID], ep); ok || slices.Contains(extra, ep) {
						f.Receipt = "已入库"
						changed = true
					} else {
						complete = false
					}
				}
			}
			if complete {
				w.Receipt = status
				changed = true
			} else {
				found = false
			}
		}
		if found && !j.CanRetry() {
			j.State = "已入库"
			j.Message = "NovaEmby 已识别作品。整剧出现不代表全部集数齐全。"
			if titlesOnly {
				j.State = "已识别作品"
				j.Message = "未开启单集索引，请自行核对具体集号。"
			}
			s.save(j)
		} else if changed {
			// Keep the verification timestamp as the baseline for subsequent scans.
			s.persist(j)
		}
	}
}
func (n *node) enqueue(j Job) error {
	s := &n.tasks
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make(map[string]bool, len(j.Works))
	for _, w := range j.Works {
		if ids[w.ID] {
			return errors.New("同一作品请选择一个来源")
		}
		ids[w.ID] = true
	}
	for _, o := range s.list {
		for _, a := range o.Works {
			if ids[a.ID] && a.pending(o) {
				return fmt.Errorf("《%s》已有执行中或待入库的任务，请先检查任务记录", a.Name)
			}
		}
	}
	if len(j.Works) == 0 || len(j.Works) > selectionLimit {
		return errors.New("请选择有效的作品数量")
	}
	// Bound the number of works and the file records in each worker snapshot.
	var jobs []Job
	j.Updated = time.Now()
	for works := range slices.Chunk(j.Works, batchLimit) {
		part := j
		part.Works = works
		if len(jobs) > 0 {
			part.Key = key()
			// Task history sorts newest first. Keep siblings in submission order.
			part.Created = j.Created.Add(-time.Duration(len(jobs)) * time.Nanosecond)
		}
		jobs = append(jobs, part)
	}
	if err := s.persist(jobs...); err != nil {
		return err
	}
	s.queue = append(s.queue, jobs...)
	n.startWorkerLocked()
	return nil
}
func (n *node) work() {
	s := &n.tasks
	for {
		s.mu.Lock()
		if len(s.queue) == 0 || s.paused != nil || n.lifetime().Err() != nil {
			s.working = false
			s.mu.Unlock()
			return
		}
		j := s.queue[0]
		s.queue[0] = Job{}
		s.queue = s.queue[1:]
		ctx, cancel := context.WithCancel(n.lifetime())
		s.cancel = cancel
		s.deadline = time.Now().Add(30 * time.Minute)
		s.timer = time.AfterFunc(30*time.Minute, cancel)
		s.current = j.Key
		s.mu.Unlock()
		n.copying.Lock()
		e := n.execute(ctx, &j)
		n.copying.Unlock()
		cancel()
		j.State = "待入库"
		j.Message = "所有所选文件均已核验，等待整理及 NovaEmby 同步。"
		for i := range j.Works {
			w := &j.Works[i]
			w.Checking = false
			if w.Remaining() || w.Problem != "" {
				j.State = "待核对"
				j.Message = "部分作品待核对。已核验文件保留。"
			}
		}
		if e != nil {
			j.State = "已停止"
			j.Message = e.Error()
			if errors.Is(e, context.Canceled) {
				j.Message = "已取消，未继续提交文件。"
			}
			markUncertain(&j)
			for _, w := range j.Works {
				for _, f := range w.Files {
					if f.State == "未确认" {
						j.State = "待核对"
					}
				}
			}
		}
		s.mu.Lock()
		if err := s.save(j); err != nil {
			j.State = "待核对"
			j.Message = err.Error()
			s.list[j.Key] = j
			s.revision++
		}
		s.timer.Stop()
		s.timer = nil
		s.cancel = nil
		s.current = ""
		s.mu.Unlock()
		// The host may have reported arrival while the last file was verifying.
		if j.State == "待入库" || j.CanRetry() {
			n.mu.RLock()
			if len(n.arrivals) > 0 {
				s.reconcileArrivals(n.own, n.cfg.prefs.IndexEpisodes, n.arrivals)
			}
			n.mu.RUnlock()
		}
	}
}

type workerRequest struct{}

var errQueuePaused = errors.New("队列已暂停")

// Pause at a file boundary. No in-flight CD2 upload is abandoned or
// replayed. Recheck the live source and destination before resuming.
func (n *node) execute(ctx context.Context, j *Job) error {
	ctx = context.WithValue(ctx, workerRequest{}, true)
	j.State = "执行中"
	total := 0
	targets := map[string]bool{}
	for index := range j.Works {
		w := &j.Works[index]
		if j.Resuming && !w.Resume {
			continue
		}
		w.Problem = ""
		if err := n.runWork(ctx, j, w, &total, targets); err != nil {
			return err
		}
		if err := n.tasks.update(*j); err != nil {
			return err
		}
	}
	if len(j.Works) == 1 && j.Works[0].Problem != "" {
		return errors.New(j.Works[0].Problem)
	}
	return ctx.Err()
}
func (n *node) runWork(ctx context.Context, j *Job, w *Work, total *int, targets map[string]bool) error {
	offset := 0
	var indexes []int
	first := true
	for {
		if err := n.tasks.wait(ctx); err != nil {
			return err
		}
		w.Checking = true
		if err := n.tasks.update(*j); err != nil {
			return err
		}
		v, err := n.plan(ctx, w.ID, w.Peer)
		w.Checking = false
		if errors.Is(err, errQueuePaused) {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if first && w.unresolved() && *total+len(v.Files)+len(v.Held) > 1500 {
			w.Problem = "本批文件总数将超过 1500，请单独核对"
			return nil
		}
		if first && w.Resume && err == nil && !w.unresolved() {
			if w.QueueScope != v.binding {
				err = errors.New("续跑来源已变化")
			}
			for _, f := range w.Files {
				if f.State == "未执行" && !slices.Contains(v.Files, f.Video) {
					err = errors.New("原文件已变化，请先核对剩余文件")
					break
				}
			}
			if err == nil {
				w.Digest = v.Digest
			}
		}
		if err == nil && w.unresolved() {
			err = w.resolve(v)
		} else if errors.Is(err, errUncertain) && w.unresolved() {
			for _, f := range v.Held {
				if w.matches(f) {
					w.Held = append(w.Held, f)
				}
			}
		}
		if err == nil && (v.Digest != w.Digest || v.Dirs[w.Label] != w.Dir) {
			err = errors.New("来源或目录发生变化，请重新核对")
		}
		if err != nil {
			*total += len(w.Held)
			w.Problem = err.Error()
			w.Uncertain = errors.Is(err, errMatchConflict) || errors.Is(err, errUncertain)
			return nil
		}
		if first {
			first = false
			*total += len(w.Files) + len(w.Held)
			if *total > 1500 {
				return w.failed(errors.New("本批文件数超过 1500，请拆分"))
			}
			for i := range w.Files {
				f := &w.Files[i]
				if f.State != "未执行" {
					continue
				}
				indexes = append(indexes, i)
				f.Target = targetName(w.ID, f.Name)
				k := strings.ToLower(w.Dir + "/" + f.Target)
				if f.Target == "" || targets[k] {
					w.Problem = "目标文件名重复或编号冲突，请核对"
					w.Uncertain = true
					return nil
				}
				targets[k] = true
			}
		}
		n.mu.RLock()
		receiver := n.receiver
		formats := n.cfg.prefs.Videos()
		same := n.cfg.Peers[w.Peer] == v.source && n.cfg.Destinations[w.Label] == w.Dir
		n.mu.RUnlock()
		if !same || receiver == nil {
			return w.failed(errors.New("好友或接收目录已变更"))
		}
		if offset == len(indexes) {
			return nil
		}
		files := make([]Video, len(indexes)-offset)
		for i, pos := range indexes[offset:] {
			files[i] = w.Files[pos].Video
		}
		completed, e := receiveChecked(context.WithValue(ctx, videoFormatsKey{}, formats), receiver, w.Dir, w.ID, files, n.fetchVerification(v), func(i int, state string) error {
			if state == "尝试秒传" {
				n.tasks.mu.Lock()
				paused := n.tasks.paused != nil
				n.tasks.mu.Unlock()
				if paused {
					return errQueuePaused
				}
			}
			f := &w.Files[indexes[offset+i]]
			f.State = state
			if state == "已核验" {
				f.Checked = time.Now()
			}
			return n.tasks.update(*j)
		})
		offset += completed
		if e == nil {
			return nil
		}
		if errors.Is(e, errQueuePaused) {
			continue
		}
		if offset < len(indexes) && w.Files[indexes[offset]].State != "未执行" {
			w.Files[indexes[offset]].Problem = e.Error()
		}
		if errors.Is(e, errTargetExists) {
			w.Problem = e.Error()
			return nil
		}
		return w.failed(e)
	}
}

// A batch is only a storage and cancellation boundary. Receipts, progress,
// filtering and retry choices belong to individual titles.
type taskRow struct {
	*Work
	Key                string
	Created            time.Time
	Index, Count       int
	LabelState, Reason string
	Active, Retry      bool
}

func taskCategory(status string, active bool) string {
	switch status {
	case "已识别作品", "已入库":
		return "done"
	case "待入库":
		return "waiting"
	case "待定", "部分待定":
		return "held"
	case "待核对", "已中断", "未确认":
		return "review"
	}
	if active {
		return "active"
	}
	return "review"
}
func (n *node) jobPage(w http.ResponseWriter, r *http.Request) {
	s := &n.tasks
	n.mu.RLock()
	shell := n.shell("转存")
	n.mu.RUnlock()
	q := r.URL.Query()
	s.mu.Lock()
	if r.Method == "GET" && q.Has("files") {
		job, ok := s.list[q.Get("files")]
		s.mu.Unlock()
		i, err := strconv.Atoi(q.Get("work"))
		if !ok || err != nil || i < 0 || i >= len(job.Works) || q.Has("id") && q.Get("id") != job.Works[i].ID {
			http.NotFound(w, r)
			return
		}
		render(w, "jobFiles", job.Works[i])
		return
	}
	var warning string
	if r.Method == "POST" {
		id := r.PostFormValue("key")
		if r.URL.Path == "/tasks/queue" && r.PostFormValue("resume") != "" {
			s.mu.Unlock()
			count, err := n.resumeSubmission(r.Context(), r.PostFormValue("resume"), r.PostFormValue("revision"))
			s.mu.Lock()
			if err != nil {
				warning = err.Error()
			} else {
				warning = fmt.Sprintf("已继续 %d 部作品，仅处理明确未执行的文件。", count)
			}
		} else if r.URL.Path == "/tasks/queue" {
			switch r.PostFormValue("paused") {
			case "1":
				if s.paused == nil {
					s.paused = make(chan struct{})
					if s.timer != nil {
						s.timer.Stop()
						s.remainingTime = time.Until(s.deadline)
					}
					s.revision++
				}
			case "0":
				if s.paused != nil {
					if s.timer != nil {
						s.deadline = time.Now().Add(s.remainingTime)
						s.timer.Reset(s.remainingTime)
					}
					close(s.paused)
					s.paused = nil
					s.revision++
					n.startWorkerLocked()
				}
			default:
				warning = "请明确选择暂停或继续"
			}
		} else if r.URL.Path == "/tasks/delete" {
			if job, ok := s.list[id]; ok {
				if job.Active() || id == s.current {
					warning = "请先取消任务，停止后再删除记录"
				} else if item := r.PostFormValue("item"); item != "" && len(job.Works) > 1 {
					idx := slices.IndexFunc(job.Works, func(w Work) bool { return w.ID == item })
					if idx < 0 {
						warning = "记录已变化，请刷新"
					} else {
						job.Works = slices.Delete(slices.Clone(job.Works), idx, idx+1)
						if err := s.persist(job); err != nil {
							warning = err.Error()
						}
					}
				} else if item != "" && (len(job.Works) != 1 || item != job.Works[0].ID) {
					warning = "记录已变化，请刷新"
				} else {
					var err error
					if s.db != nil {
						_, err = s.db.Exec("DELETE FROM tasks WHERE id=?", id)
					}
					if err != nil {
						warning = "删除失败，请检查任务数据库"
					} else {
						delete(s.list, id)
						s.revision++
					}
				}
			}
		} else if s.current == id && s.cancel != nil {
			s.cancel()
		} else {
			for i, j := range s.queue {
				if j.Key == id {
					j.State = "已停止"
					j.Message = "已取消排队"
					if s.save(j) == nil {
						s.queue = slices.Delete(s.queue, i, i+1)
					}
					break
				}
			}
		}
	}
	revision := strconv.FormatUint(s.revision, 10)
	if r.Method == "GET" && r.URL.Query().Get("partial") == "1" && r.URL.Query().Get("revision") == revision {
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	const perPage = 10
	state := q.Get("state")
	switch state {
	case "active", "held", "review", "waiting", "done":
	default:
		state = ""
	}
	paused := s.paused != nil
	jobs := s.snapshot()
	s.mu.Unlock()
	sortJobs(jobs)
	var groups []submission
	if state == "review" || state == "" {
		groups = submissions(jobs)
	}
	counts := map[string]int{}
	pending := map[string]bool{}
	var all []taskRow
	for _, j := range jobs {
		for i := range j.Works {
			work := &j.Works[i]
			if work.pending(j) {
				pending[work.ID] = true
			}
			status := work.Status(j.State)
			category := taskCategory(status, j.Active())
			if paused && category == "active" && status != "尝试秒传" && status != "核验中" {
				status = "已暂停"
			}
			counts[category]++
			counts[""]++
			if state != "" && category != state {
				continue
			}
			reason := work.Problem
			if reason == "" && len(work.Held) > 0 {
				reason = fmt.Sprintf("%d 个文件的编号无法确认，已留待核对", len(work.Held))
			}
			if reason == "" && category == "review" {
				reason = j.Message
			}
			all = append(all, taskRow{Work: work, Key: j.Key, Index: i, Count: len(j.Works), Created: j.Created, LabelState: status, Reason: reason, Active: j.Active(), Retry: j.CanRetry() && work.Remaining()})
		}
	}
	pages := max(1, (len(all)+perPage-1)/perPage)
	page, _ := strconv.Atoi(q.Get("page"))
	page = max(1, min(page, pages))
	tmpl := "tasks.html"
	if r.Method == "POST" || q.Get("partial") == "1" {
		tmpl = "jobList"
	}
	render(w, tmpl, struct {
		Shell
		Jobs                     []taskRow
		Paused                   bool
		Groups                   []submission
		Counts                   map[string]int
		Pending                  map[string]bool
		Revision, State, Warning string
		Page, Pages, Prev, Next  int
	}{shell, all[(page-1)*perPage : min(len(all), page*perPage)], paused, groups, counts, pending, revision, state, warning, page, pages, page - 1, page + 1})
}
