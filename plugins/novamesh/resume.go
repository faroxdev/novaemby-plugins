package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Only direct submissions have a saved source, quality and destination.
// In 0.7.0 a missing file list means preflight never finished. For a recorded
// list, even one attempted but unconfirmed file must stay out of the retry.
func (w Work) resumable() bool {
	if w.QueueScope == "" || w.Receipt != "" || w.Uncertain || len(w.Held) > 0 || strings.Contains(w.Problem, "多个候选或编号冲突") {
		return false
	}
	if len(w.Files) == 0 {
		return true
	}
	return slices.ContainsFunc(w.Files, func(f TaskFile) bool { return f.State == "未执行" })
}

type submission struct {
	Key, Peer string
	Created   time.Time
	Count     int
	jobs      []Job
}

// Older queues have no batch ID. The writer assigned successive timestamps
// exactly one nanosecond apart within a submission. Never group by display
// date, minute, title or peer alone.
func submissions(sorted []Job) []submission {
	var out []submission
	for i := 0; i < len(sorted); {
		first := sorted[i]
		k := i + 1
		for k < len(sorted) && ((first.Submission != "" && sorted[k].Submission == first.Submission) || (first.Submission == "" && k-i < (selectionLimit+batchLimit-1)/batchLimit && sorted[k].Submission == "" && sorted[k-1].Created.Sub(sorted[k].Created) == time.Nanosecond)) {
			k++
		}
		g := submission{Key: first.Key, Created: first.Created, jobs: sorted[i:k]}
		active := false
		for _, j := range g.jobs {
			if j.Active() {
				active = true
			}
			if !j.CanRetry() {
				continue
			}
			for _, w := range j.Works {
				if !w.resumable() {
					continue
				}
				if g.Count == 0 {
					g.Peer = w.Peer
				} else if g.Peer != w.Peer {
					g.Peer = "多位好友"
				}
				g.Count++
			}
		}
		if !active && g.Count > 0 && g.Count <= selectionLimit {
			out = append(out, g)
		}
		i = k
	}
	return out
}
func sortJobs(jobs []Job) {
	slices.SortFunc(jobs, func(a, b Job) int {
		if c := b.Created.Compare(a.Created); c != 0 {
			return c
		}
		return strings.Compare(b.Key, a.Key)
	})
}
func (s *taskStore) snapshot() []Job {
	jobs := make([]Job, 0, len(s.list))
	for _, j := range s.list {
		jobs = append(jobs, j)
	}
	return jobs
}

// A restart changes the CD2 connection generation. Only an explicit admin
// action can rebind stopped items. Check the current scope here and again in
// the worker, before any write. Never launch on startup.
func (n *node) resumeSubmission(ctx context.Context, key, version string) (int, error) {
	s := &n.tasks
	s.mu.Lock()
	rev := s.revision
	jobs := s.snapshot()
	s.mu.Unlock()
	stale := errors.New("转存记录已变化，请刷新后重试")
	if fmt.Sprint(rev) != version {
		return 0, stale
	}
	sortJobs(jobs)
	var group submission
	for _, g := range submissions(jobs) {
		if g.Key == key {
			group = g
			break
		}
	}
	if group.Key == "" {
		return 0, stale
	}
	skip := map[string]bool{}
	for _, j := range jobs {
		for _, w := range j.Works {
			if w.pending(j) || j.Created.After(group.Created) {
				skip[w.ID] = true
			}
		}
	}
	var ready []Job
	count := 0
	for _, j := range group.jobs {
		if !j.CanRetry() {
			continue
		}
		j.Works = slices.Clone(j.Works)
		selected := false
		for i := range j.Works {
			w := &j.Works[i]
			w.Resume = false
			w.overflow = false
			w.RetryAt = time.Time{}
			if !w.resumable() || skip[w.ID] {
				continue
			}
			v, err := n.buildPlan(ctx, w.ID, w.Peer, false, w.Quality, w.Rule)
			if err != nil || v.Name != w.Name || v.Dirs[w.Label] != w.Dir || !browseDir(w.Dir) {
				continue
			}
			skip[w.ID] = true
			w.QueueScope = v.binding
			w.Resume = true
			w.Deferrals = 0
			w.Problem = ""
			w.Files = slices.Clone(w.Files)
			count++
			selected = true
		}
		if selected {
			j.Resuming = true
			j.Deferred = false
			j.State = "排队中"
			j.Message = ""
			j.Updated = time.Now()
			ready = append(ready, j)
		}
	}
	if count == 0 {
		return 0, errors.New("没有可以直接继续的明细，请核对当前片单、授权和接收目录")
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.revision != rev {
		return 0, stale
	}
	if err := s.persist(ready...); err != nil {
		return 0, err
	}
	s.queue = append(s.queue, ready...)
	n.startWorkerLocked()
	return count, nil
}
