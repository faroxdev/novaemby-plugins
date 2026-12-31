package main

import (
	"fmt"
	"net/http"
	"time"
)

type changes struct {
	baseline        map[string]bool
	group           string
	note, watchNote string
}

func (n *node) updateChanges() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.own.Updating || len(n.own.Titles) == 0 || n.status[n.cfg.Name] != "" || len(n.peers) == 0 {
		return
	}
	for name, p := range n.cfg.Peers {
		if p.URL != "" && (n.peers[name].Updating || stale(n.peers[name])) {
			return
		}
	}
	keys := map[string]string{}
	next := map[string]bool{}
	for name := range n.peers {
		if n.status[name] != "" {
			return
		}
		keys[name] = n.cfg.Peers[name].URL
		m := n.comparison(name)
		for id, gaps := range m.Need {
			if now, ok := m.resolved[id]; ok {
				if len(now) == 0 {
					continue
				}
				gaps = now
			}
			if len(gaps) == 0 {
				next[id] = true
			}
			for _, k := range gaps {
				next[fmt.Sprintf("%s/%d", id, k)] = true
			}
		}
	}
	c := &n.changes
	group := fingerprint(keys)
	if c.baseline != nil && c.group == group {
		plus, minus := 0, 0
		for k := range next {
			if !c.baseline[k] {
				plus++
			}
		}
		for k := range c.baseline {
			if !next[k] {
				minus++
			}
		}
		if plus+minus > 0 {
			c.note = fmt.Sprintf("%s 片单变化 · 新增 %d 项差异，减少 %d 项（按整部或单集计）", time.Now().Format("01-02 15:04"), plus, minus)
		}
	} else {
		c.note = ""
	}
	c.group = group
	c.baseline = next
}
func (n *node) updates(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	if r.Method == "POST" {
		n.changes.note, n.changes.watchNote = "", ""
	}
	text := n.changes.note
	shows, eps := 0, 0
	for id, s := range n.cfg.prefs.Watches {
		if s.Mode == "auto" {
			continue
		}
		row := n.watchRow(id, s)
		if len(row.Gaps) > 0 {
			shows++
			eps += len(row.Gaps)
		}
	}
	watch := n.changes.watchNote
	if shows > 0 {
		watch = fmt.Sprintf("追剧 · %d 部共缺 %d 集", shows, eps)
	}
	n.mu.Unlock()
	if watch != "" {
		render(w, "watchNotice", watch)
	}
	if text != "" {
		render(w, "changes", text)
	}
}
