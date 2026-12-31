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
	Subtitles string `json:",omitempty"`
	Pairing   string `json:",omitempty"`
	Peer      string `json:",omitempty"`
	Video
	State            string
	Target           string `json:",omitempty"`
	Receipt, Problem string `json:",omitempty"`
	Checked          time.Time
}
type Work struct {
	overflow                           bool
	WatchKey                           string      `json:",omitempty"`
	Only                               []int       `json:",omitempty"`
	RetryAt                            time.Time   `json:",omitzero"`
	Deferrals                          int         `json:",omitempty"`
	Rule                               VersionRule `json:",omitzero"`
	Receipt, Problem                   string      `json:",omitempty"`
	ID, Name, Peer, Dir, Label, Digest string
	QueueScope, Quality, Raw           string `json:",omitempty"`
	Files                              []TaskFile
	Held                               []Video `json:",omitempty"`
	Uncertain                          bool    `json:",omitempty"`
	Resume                             bool    `json:",omitempty"`
	Checking                           bool    `json:",omitempty"`
}
type Job struct {
	Submission          string `json:",omitempty"`
	Deferred            bool   `json:",omitempty"`
	Key, State, Message string
	Created, Updated    time.Time
	Works               []Work
	Resuming            bool `json:",omitempty"`
}

func (j Job) Active() bool      { return j.State == "排队中" || j.State == "执行中" }
func (j Job) CanRetry() bool    { return j.State == "已停止" || j.State == "待核对" }
func (w Work) unresolved() bool { return w.QueueScope != "" && len(w.Files) == 0 }
func (w Work) matches(f Video) bool {
	return w.Rule.accepts(f, w.Quality) && (len(w.Only) == 0 || slices.Contains(w.Only, episodeOf(f.Name)))
}
func (w Work) matchCount(v Preview) int {
	n := len(w.selectFiles(v.Files))
	for _, f := range v.Held {
		if w.matches(f) {
			n++
		}
	}
	return n
}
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
	if !w.RetryAt.IsZero() && (parent == "排队中" || parent == "执行中") {
		return "等待好友恢复"
	}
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
	timer, wake   *time.Timer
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
	if _, e = db.Exec(progressSchema); e != nil {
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
	if e = s.restoreProgress(); e != nil {
		db.Close()
		return e
	}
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
		snapshots[i] = cloneJob(j)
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
	j.Submission = j.Key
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

// Deferred batches keep their original cancellation and history key. A
// cooling peer never occupies the worker or triggers a replay of a write.
func (s *taskStore) nextJob() (int, time.Time) {
	var next time.Time
	now := time.Now()
	for i, j := range s.queue {
		if !j.Deferred {
			return i, next
		}
		for _, w := range j.Works {
			if w.RetryAt.IsZero() {
				continue
			}
			if !w.RetryAt.After(now) {
				return i, next
			}
			if next.IsZero() || w.RetryAt.Before(next) {
				next = w.RetryAt
			}
		}
	}
	return -1, next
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
		idx, ready := s.nextJob()
		if idx < 0 {
			s.working = false
			if s.wake != nil {
				s.wake.Stop()
			}
			s.wake = time.AfterFunc(max(time.Until(ready), time.Millisecond), func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				if n.lifetime().Err() == nil {
					n.startWorkerLocked()
				}
			})
			s.mu.Unlock()
			return
		}
		j := s.queue[idx]
		s.queue = slices.Delete(s.queue, idx, idx+1)
		ctx, stop := context.WithCancelCause(n.lifetime())
		cancel := func() { stop(context.Canceled) }
		s.cancel = cancel
		s.deadline = time.Now().Add(30 * time.Minute)
		s.timer = time.AfterFunc(30*time.Minute, func() { stop(context.DeadlineExceeded) })
		s.current = j.Key
		s.mu.Unlock()
		n.copying.Lock()
		e := n.execute(ctx, &j)
		n.copying.Unlock()
		if e == nil {
			e = ctx.Err()
		}
		cancel()
		var next Job
		if e == nil {
			next = j.splitOverflow()
		}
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
			if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
				j.Message = "本批执行超过 30 分钟，已超时停止。请核对未确认的文件。"
			} else if n.lifetime().Err() != nil {
				j.Message = "服务关闭，已停止转存。"
			} else if errors.Is(e, context.Canceled) {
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
		j.Deferred = e == nil && slices.ContainsFunc(j.Works, func(w Work) bool { return !w.RetryAt.IsZero() })
		if j.Deferred {
			j.State, j.Message = "排队中", "等待好友恢复"
		}
		s.mu.Lock()
		j.Updated = time.Now()
		snapshots := []Job{j}
		if next.Key != "" {
			snapshots = append(snapshots, next)
		}
		if err := s.persist(snapshots...); err != nil {
			j.Works = append(j.Works, next.Works...)
			j.State = "待核对"
			j.Message = err.Error()
			s.list[j.Key] = j
			s.revision++
		} else {
			if next.Key != "" {
				s.queue = append(s.queue, next)
			}
			if j.Deferred {
				s.queue = append(s.queue, j)
			}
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

// Split only untouched direct selections. Persist both sides together so
// a crash never leaves a duplicate work or an invisible continuation.
func (j *Job) splitOverflow() Job {
	var next Job
	j.Works = slices.DeleteFunc(j.Works, func(w Work) bool {
		if !w.overflow || !w.unresolved() {
			return false
		}
		if next.Key == "" {
			if j.Submission == "" {
				j.Submission = j.Key
			}
			next = Job{Key: key(), Submission: j.Submission, State: "排队中", Created: j.Created, Updated: time.Now(), Resuming: j.Resuming}
		}
		w.overflow = false
		next.Works = append(next.Works, w)
		return true
	})
	return next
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
	if j.Deferred {
		for _, w := range j.Works {
			total += len(w.Held) + len(w.Files)
			for _, f := range w.Files {
				targets[foldedName(w.Dir+"/"+f.Target)] = true
			}
		}
	}
	for index := range j.Works {
		w := &j.Works[index]
		if j.Deferred && (w.RetryAt.IsZero() || time.Now().Before(w.RetryAt)) {
			continue
		}
		w.RetryAt = time.Time{}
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
		if first && w.unresolved() && *total >= 1500 {
			w.overflow = true
			return nil
		}
		w.Checking = true
		if err := n.tasks.update(*j); err != nil {
			return err
		}
		v, err := n.buildPlan(ctx, w.ID, w.Peer, true, w.Quality, w.Rule)
		w.Checking = false
		if errors.Is(err, errQueuePaused) {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var cool *cooldownError
		if first && w.unresolved() && errors.As(err, &cool) && w.Deferrals < 2 && time.Until(cool.until) <= 5*time.Minute {
			if cool.requested {
				w.Deferrals++
			}
			w.RetryAt = cool.until
			return nil
		}
		if first && w.unresolved() && *total > 1000 && (err == nil || errors.Is(err, errUncertain)) && *total+w.matchCount(v) > 1500 {
			w.overflow = true
			return nil
		}
		if first && w.Resume && err == nil && !w.unresolved() {
			if w.QueueScope != v.binding {
				err = errors.New("续跑来源已变化")
			}
			for _, f := range w.Files {
				if f.State == "未执行" && (!slices.Contains(v.Files, f.Video) || f.Peer != v.From(f.Video)) {
					err = errors.New("原文件已变化，请先核对剩余文件")
					break
				}
			}
			if err == nil {
				w.Digest, w.Raw = v.Digest, v.raw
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
		// A local arrival may narrow the plan after pausing. Accept only
		// identical upstream manifests with all remaining files still present.
		if !first && err == nil && w.Raw != "" && w.Raw == v.raw {
			for _, pos := range indexes[offset:] {
				if !slices.Contains(v.Files, w.Files[pos].Video) || w.Files[pos].Peer != v.From(w.Files[pos].Video) {
					err = errors.New("剩余文件已入库或匹配状态变化，请核对")
					break
				}
			}
			if err == nil {
				w.Digest = v.Digest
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
				if f.Peer != "" && v.senders[f.Peer] != nil {
					f.Pairing = policyID(f.Peer, v.senders[f.Peer])
				} else if v.source != nil {
					f.Pairing = policyID(w.Peer, v.source)
				}
				k := foldedName(w.Dir + "/" + f.Target)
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
		same := n.watchValid(w) && v.live(n.cfg) && n.cfg.Destinations[w.Label] == w.Dir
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
		// Save the resolved list and its indexes once. File transitions below
		// are small, durable deltas until the next full checkpoint.
		if err := n.tasks.update(*j); err != nil {
			return err
		}
		completed, e := receiveChecked(context.WithValue(ctx, videoFormatsKey{}, formats), receiver, w.Dir, w.ID, files, n.verificationFor(v), func(i int, state string) error {
			if state == "尝试秒传" {
				n.mu.RLock()
				valid := n.watchValid(w) && v.live(n.cfg) && n.cfg.Destinations[w.Label] == w.Dir
				if w.WatchKey != "" && valid {
					valid = slices.Contains(n.watchRow(w.ID, n.cfg.prefs.Watches[w.ID]).Gaps, episodeOf(files[i].Name))
				}
				n.mu.RUnlock()
				if !valid {
					return errors.New("订阅、来源或接收目录已变化")
				}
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
			if err := n.tasks.fileProgress(j, w, indexes[offset+i]); err != nil {
				return err
			}
			if state == "已核验" {
				name := f.Peer
				if name == "" {
					name = w.Peer
				}
				n.mu.RLock()
				enabled := n.cfg.policy(name).ReceiveSubtitles
				n.mu.RUnlock()
				if enabled {
					f.Subtitles = n.syncSubtitles(ctx, *w, *f, true).Status
				}
			}
			return nil
		})
		offset += completed
		if e == nil {
			return nil
		}
		if errors.Is(e, errQueuePaused) {
			continue
		}
		if offset < len(indexes) && w.Files[indexes[offset]].State != "未执行" {
			f := &w.Files[indexes[offset]]
			f.Problem = e.Error()
			var failed fileFailure
			if errors.As(e, &failed) && ctx.Err() == nil && !errors.Is(e, errCancelUnknown) {
				// Checkpoint before moving on. Never replay an ambiguous write.
				f.State = "未确认"
				w.Problem = e.Error()
				return nil
			}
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
		} else if r.URL.Path == "/tasks/delete" && r.PostFormValue("completed") == "1" {
			warning = s.clearDone(r.PostFormValue("revision"))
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
	state := q.Get("state")
	switch state {
	case "active", "held", "review", "waiting", "done":
	default:
		state = ""
	}
	paused := s.paused != nil
	jobs := s.snapshot()
	s.mu.Unlock()
	if r.Method == "POST" && r.URL.Path == "/tasks/delete" {
		n.audit.clear()
	}
	sortJobs(jobs)
	var groups []submission
	if state == "review" || state == "" {
		groups = submissions(jobs)
	}
	page, _ := strconv.Atoi(q.Get("page"))
	v := taskView{Shell: shell, Paused: paused, Groups: groups, Revision: revision, State: state, Warning: warning, Page: page}
	v.build(jobs, r)
	if r.Method == "GET" && q.Get("report") == "1" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="novamesh-tasks.json"`)
		json.NewEncoder(w).Encode(struct {
			Version string
			Paused  bool
			Totals  taskStats
			States  map[string]int
		}{manifestInfo.Version, paused, v.Stats, v.Counts})
		return
	}
	tmpl := "tasks.html"
	if r.Method == "POST" || q.Get("partial") == "1" {
		tmpl = "jobList"
	}
	render(w, tmpl, v)
}
