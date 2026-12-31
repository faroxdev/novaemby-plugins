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
	State   string
	Checked time.Time
}
type Work struct {
	ID, Name, Peer, Dir, Label, Digest string
	Files                              []TaskFile
}
type Job struct {
	Key, State, Message string
	Created, Updated    time.Time
	Works               []Work
}

func (j Job) Active() bool   { return j.State == "排队中" || j.State == "执行中" }
func (j Job) CanRetry() bool { return j.State == "已停止" || j.State == "待核对" }
func (w Work) Remaining() bool {
	return slices.ContainsFunc(w.Files, func(f TaskFile) bool { return f.State != "已核验" })
}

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
	revision uint64
	mu       sync.Mutex
	db       *sql.DB
	list     map[string]Job
	queue    []Job
	working  bool
	cancel   context.CancelFunc
	current  string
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
	raw, e := json.Marshal(j)
	if e != nil {
		return e
	}
	if s.db != nil {
		if _, e = s.db.Exec("INSERT OR REPLACE INTO tasks(id,body) VALUES(?,?)", j.Key, raw); e != nil {
			return errors.New("任务记录写入失败，已停止，请检查 CD2")
		}
	}
	var snap Job
	if e = json.Unmarshal(raw, &snap); e != nil {
		return e
	}
	if s.list == nil {
		s.list = map[string]Job{}
	}
	s.revision++
	s.list[j.Key] = snap
	return nil
}
func (s *taskStore) update(j Job) error { s.mu.Lock(); defer s.mu.Unlock(); return s.save(j) }
func (s *taskStore) pending() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for _, j := range s.list {
		if j.Active() || j.State == "待入库" {
			for _, w := range j.Works {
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
		if j.State != "待入库" || arrivals == nil && !l.Updated.After(j.Updated) {
			continue
		}
		found, titlesOnly := true, false
		for _, w := range j.Works {
			extra, arrived := arrivals[w.ID]
			if !arrived && (l.Titles[w.ID].ID == "" || !l.Updated.After(j.Updated)) {
				found = false
				break
			}
			if strings.HasPrefix(w.ID, "tv/") {
				for _, f := range w.Files {
					if ep := episodeOf(f.Name); ep != 0 {
						if !indexEpisodes {
							titlesOnly = true
							continue
						}
						if _, ok := slices.BinarySearch(l.Episodes[w.ID], ep); !ok && !slices.Contains(extra, ep) {
							found = false
							break
						}
					}
				}
			}
		}
		if found {
			j.State = "已入库"
			j.Message = "NovaEmby 已识别作品。整剧出现不代表全部集数齐全。"
			if titlesOnly {
				j.State = "已识别作品"
				j.Message = "文件已核验，NovaEmby 已识别作品。未开启季集索引，请自行核对具体集号。"
			}
			s.save(j)
		}
	}
}
func (n *node) enqueue(j Job) error {
	s := &n.tasks
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, o := range s.list {
		if !o.Active() && o.State != "待入库" {
			continue
		}
		for _, a := range o.Works {
			for _, b := range j.Works {
				if a.ID == b.ID {
					return errors.New("已有执行中或待入库的任务，请先检查任务记录")
				}
			}
		}
	}
	if e := s.save(j); e != nil {
		return e
	}
	s.queue = append(s.queue, j)
	if !s.working {
		s.working = true
		n.launch(n.work)
	}
	return nil
}
func (n *node) work() {
	s := &n.tasks
	for {
		s.mu.Lock()
		if len(s.queue) == 0 || n.lifetime().Err() != nil {
			s.working = false
			s.mu.Unlock()
			return
		}
		j := s.queue[0]
		s.queue = s.queue[1:]
		ctx, cancel := context.WithTimeout(n.lifetime(), 30*time.Minute)
		s.cancel = cancel
		s.current = j.Key
		s.mu.Unlock()
		n.copying.Lock()
		e := n.execute(ctx, &j)
		n.copying.Unlock()
		cancel()
		j.State = "待入库"
		j.Message = "所有所选文件均已核验，等待整理及 NovaEmby 同步。"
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
		s.cancel = nil
		s.current = ""
		s.mu.Unlock()
		// The host may have reported arrival while the last file was verifying.
		if j.State == "待入库" {
			n.mu.RLock()
			if len(n.arrivals) > 0 {
				s.reconcileArrivals(n.own, n.cfg.prefs.IndexEpisodes, n.arrivals)
			}
			n.mu.RUnlock()
		}
	}
}
func (n *node) execute(ctx context.Context, j *Job) error {
	j.State = "执行中"
	if err := n.tasks.update(*j); err != nil {
		return err
	}
	for _, w := range j.Works {
		if err := ctx.Err(); err != nil {
			return err
		}
		v, err := n.plan(ctx, w.ID, w.Peer)
		if err != nil {
			return err
		}
		if v.Digest != w.Digest || v.Dirs[w.Label] != w.Dir {
			return errors.New("来源或目录发生变化，已停止")
		}
		files := make([]Video, len(w.Files))
		for i, f := range w.Files {
			files[i] = f.Video
		}
		n.mu.RLock()
		receiver := n.receiver
		n.mu.RUnlock()
		_, e := receiveChecked(ctx, receiver, w.Dir, files, n.fetchVerification(v), func(i int, state string) error {
			w.Files[i].State = state
			if state == "已核验" {
				w.Files[i].Checked = time.Now()
			}
			return n.tasks.update(*j)
		})
		if e != nil {
			return fmt.Errorf("《%s》 · %w", w.Name, e)
		}
	}
	return nil
}
func (j Job) Category() string {
	switch {
	case j.Active():
		return "active"
	case j.CanRetry():
		return "review"
	case j.State == "待入库":
		return "waiting"
	default:
		return "done"
	}
}

func (n *node) jobPage(w http.ResponseWriter, r *http.Request) {
	s := &n.tasks
	n.mu.RLock()
	shell := n.shell("任务")
	n.mu.RUnlock()
	q := r.URL.Query()
	s.mu.Lock()
	if r.Method == "GET" && q.Has("files") {
		job, ok := s.list[q.Get("files")]
		s.mu.Unlock()
		i, err := strconv.Atoi(q.Get("work"))
		if !ok || err != nil || i < 0 || i >= len(job.Works) {
			http.NotFound(w, r)
			return
		}
		render(w, "jobFiles", job.Works[i])
		return
	}
	if r.Method == "POST" {
		id := r.PostFormValue("key")
		if s.current == id && s.cancel != nil {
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
	case "active", "review", "waiting", "done":
	default:
		state = ""
	}
	var all []Job
	counts := map[string]int{}
	pending := map[string]bool{}
	for _, j := range s.list {
		category := j.Category()
		counts[category]++
		counts[""]++
		if state == "" || category == state {
			all = append(all, j)
		}
		if j.Active() || j.State == "待入库" {
			for _, work := range j.Works {
				pending[work.ID] = true
			}
		}
	}
	s.mu.Unlock()
	slices.SortFunc(all, func(a, b Job) int {
		if c := b.Created.Compare(a.Created); c != 0 {
			return c
		}
		return strings.Compare(b.Key, a.Key)
	})
	pages := max(1, (len(all)+perPage-1)/perPage)
	page, _ := strconv.Atoi(q.Get("page"))
	page = max(1, min(page, pages))
	tmpl := "tasks.html"
	if r.Method == "POST" || q.Get("partial") == "1" {
		tmpl = "jobList"
	}
	render(w, tmpl, struct {
		Shell
		Jobs                    []Job
		Counts                  map[string]int
		Pending                 map[string]bool
		Revision, State         string
		Page, Pages, Prev, Next int
	}{shell, all[(page-1)*perPage : min(len(all), page*perPage)], counts, pending, revision, state, page, pages, page - 1, page + 1})
}
