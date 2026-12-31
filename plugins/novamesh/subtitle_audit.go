package main

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type subtitleEntry struct {
	Key, Job, Title, Name, Peer string
	Work, File                  int
	subtitleResult
}

// A confirmation from an older browser tab must not select a new
// destination or a changed set of tracks for the same historical job.
func (e subtitleEntry) RepairKey() string { return fingerprint([]string{e.Key, e.seal}) }

type subtitleAudit struct {
	search             subtitleSearch
	mu                 sync.Mutex
	rows               []subtitleEntry
	cancel             context.CancelFunc
	done               int
	repairing, discard bool
}
type auditView struct {
	Shell
	Mapping
	Rows                                                  []subtitleEntry
	Running                                               bool
	Done, Total, Missing, Issues, Page, Prev, Next, Pages int
	Filter, Message                                       string
}

func (a *subtitleAudit) clear() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.search = subtitleSearch{}
	if a.cancel != nil {
		a.discard = true
		a.cancel()
		return
	}
	a.rows = nil
	a.done = 0
}
func (n *node) auditItem(e subtitleEntry) (Work, TaskFile, bool) {
	n.tasks.mu.Lock()
	defer n.tasks.mu.Unlock()
	j := n.tasks.list[e.Job]
	if j.Active() || len(j.Works) <= e.Work {
		return Work{}, TaskFile{}, false
	}
	w := j.Works[e.Work]
	if len(w.Files) <= e.File {
		return Work{}, TaskFile{}, false
	}
	f := w.Files[e.File]
	return w, f, f.State == "已核验" && e.Key == auditKey(j.Key, w, f)
}
func auditKey(job string, w Work, f TaskFile) string {
	return fingerprint([]any{job, w.ID, w.Dir, w.Peer, f.Peer, f.Pairing, f.Video, f.Target})
}

// No automatic writes from history. The UI must explicitly ask to repair a
// specific missing track set and we re-read the live source and destination.
func (n *node) startAudit(mapping Mapping) error {
	if (mapping.To != "" && !browseDir(mapping.To)) || (mapping.From != "" && (mapping.To == "" || !browseDir(mapping.From))) {
		return errors.New("请填写有效的绝对目录，并选择对应的 CD2 整理目录")
	}
	n.mu.RLock()
	search := subtitleSearch{Mapping: mapping, receiver: n.receiverVersion, catalog: n.binding(localSource)}
	n.mu.RUnlock()
	a := &n.audit
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cancel != nil || a.repairing {
		return errors.New("正在核对或补传字幕")
	}
	n.tasks.mu.Lock()
	jobs := n.tasks.snapshot()
	n.tasks.mu.Unlock()
	sortJobs(jobs)
	a.search = search
	a.rows = nil
	a.done = 0
	seen := map[string]bool{}
	for _, j := range jobs {
		if j.Active() {
			continue
		}
		for i, w := range j.Works {
			for k, f := range w.Files {
				if f.State != "已核验" {
					continue
				}
				peer := cmp.Or(f.Peer, w.Peer)
				name := cmp.Or(f.Target, f.Name)
				id := fingerprint([]any{peer, w.Dir, name, f.SHA1})
				if seen[id] {
					continue
				}
				seen[id] = true
				a.rows = append(a.rows, subtitleEntry{Job: j.Key, Key: auditKey(j.Key, w, f), Work: i, File: k, Title: w.Name, Name: name, Peer: peer})
			}
		}
	}
	if len(a.rows) == 0 {
		return errors.New("暂无可核对的已核验视频")
	}
	ctx, cancel := context.WithCancel(n.lifetime())
	a.cancel = cancel
	n.launch(func() {
		defer cancel()
		defer func() {
			a.mu.Lock()
			a.cancel = nil
			if a.discard {
				a.discard = false
				a.rows = nil
				a.done = 0
			}
			a.mu.Unlock()
		}()
		for i, entry := range a.rows {
			if ctx.Err() != nil {
				return
			}
			w, f, ok := n.auditItem(entry)
			res := subIssue("任务记录已变化")
			if ok {
				res = n.syncSubtitleSet(ctx, w, f, false, "", &search)
			}
			if ctx.Err() != nil {
				return
			}
			a.mu.Lock()
			a.rows[i].subtitleResult = res
			a.done++
			a.mu.Unlock()
			n.mu.RLock()
			enabled := n.cfg.policy(entry.Peer).ReceiveSubtitles
			n.mu.RUnlock()
			if enabled && i+1 < len(a.rows) {
				select {
				case <-ctx.Done():
					return
				case <-time.After(150 * time.Millisecond):
				}
			}
		}
	})
	return nil
}
func (n *node) repairSubtitle(ctx context.Context, key string) string {
	a := &n.audit
	a.mu.Lock()
	idx := slices.IndexFunc(a.rows, func(e subtitleEntry) bool { return e.Missing > 0 && e.RepairKey() == key })
	if a.cancel != nil || a.repairing || idx < 0 {
		a.mu.Unlock()
		return "请先完成核对，并选择缺字幕的视频"
	}
	entry := a.rows[idx]
	search := a.search
	a.repairing = true
	a.mu.Unlock()
	defer func() { a.mu.Lock(); a.repairing = false; a.mu.Unlock() }()
	if !n.copying.TryLock() {
		return "转存正在进行，请在队列空闲时补传字幕"
	}
	defer n.copying.Unlock()
	w, f, ok := n.auditItem(entry)
	if !ok {
		return "原任务已变化，请重新核对"
	}
	result := n.syncSubtitleSet(ctx, w, f, true, entry.seal, &search)
	if !result.Issue {
		// Keep the original receipt timestamp. A subtitle write is not a new video transfer.
		n.tasks.mu.Lock()
		j := n.tasks.list[entry.Job]
		if !j.Active() && len(j.Works) > entry.Work {
			current := j.Works[entry.Work]
			if len(current.Files) > entry.File && auditKey(j.Key, current, current.Files[entry.File]) == entry.Key {
				j = cloneJob(j)
				j.Works[entry.Work].Files[entry.File].Subtitles = result.Status
				if err := n.tasks.persist(j); err != nil {
					result.Status += "，转存记录更新失败"
				}
			}
		}
		n.tasks.mu.Unlock()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cancel == nil && idx < len(a.rows) && a.rows[idx].Key == entry.Key {
		a.rows[idx].subtitleResult = result
	}
	return result.Status
}
func (n *node) auditSubtitles(w http.ResponseWriter, r *http.Request) {
	a := &n.audit
	v := auditView{Filter: r.URL.Query().Get("filter")}
	if r.Method == "POST" {
		switch r.PostFormValue("op") {
		case "start":
			if e := n.startAudit(Mapping{From: strings.TrimSpace(r.PostFormValue("from")), To: strings.TrimSpace(r.PostFormValue("to"))}); e != nil {
				v.Message = e.Error()
			}
		case "stop":
			a.mu.Lock()
			if a.cancel != nil {
				a.cancel()
			}
			a.mu.Unlock()
		case "repair":
			v.Message = n.repairSubtitle(r.Context(), r.PostFormValue("key"))
		default:
			http.Error(w, "invalid", 400)
			return
		}
	}
	a.mu.Lock()
	v.Mapping = a.search.Mapping
	v.Done, v.Total, v.Running = a.done, len(a.rows), a.cancel != nil
	for _, e := range a.rows[:a.done] {
		v.Missing += e.Missing
		if e.Issue {
			v.Issues++
		}
		if v.Filter == "missing" && e.Missing == 0 || v.Filter == "issues" && !e.Issue {
			continue
		}
		v.Rows = append(v.Rows, e)
	}
	a.mu.Unlock()
	slices.SortStableFunc(v.Rows, func(a, b subtitleEntry) int {
		if a.Missing != b.Missing {
			return cmp.Compare(b.Missing, a.Missing)
		}
		return strings.Compare(a.Title, b.Title)
	})
	v.Pages = max(1, (len(v.Rows)+19)/20)
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	v.Page = max(1, min(v.Pages, page))
	v.Prev, v.Next = v.Page-1, v.Page+1
	v.Rows = v.Rows[(v.Page-1)*20 : min(v.Page*20, len(v.Rows))]
	n.mu.RLock()
	v.Shell = n.shell("转存")
	n.mu.RUnlock()
	if r.Method == "POST" || r.URL.Query().Has("partial") {
		render(w, "audit", v)
		return
	}
	render(w, "subtitles.html", v)
}
