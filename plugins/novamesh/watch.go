package main

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

type Subscription struct {
	Name, Peer, Mode, Quality, Target, Scope, Key string
	Reserved                                      []int `json:",omitempty"`
}
type watchRow struct {
	Subscription
	ID, Status string
	Gaps       []int
	Ready      bool
}

func (w watchRow) Ranges() string { return strings.Join(Source{Missing: w.Gaps}.Ranges(), "、") }
func (w watchRow) ModeLabel() string {
	switch w.Mode {
	case "auto":
		return "自动转存"
	case "confirm":
		return "确认后转存"
	default:
		return "仅提醒"
	}
}

type watchView struct {
	Current Subscription
	Query   string
	Titles  []Title
	Peers   []string
	Rows    []watchRow
}

func (n *node) watchScope(id string, s Subscription) string {
	p := n.cfg.Peers[s.Peer]
	if p == nil {
		return ""
	}
	base := []any{id, n.binding(localSource), policyID(s.Peer, p)}
	if s.Mode != "notify" {
		base = append(base, n.cfg.CD2Write.URL, n.cfg.CD2Write.token, n.cfg.Destinations[s.Target], n.cfg.prefs.Rule)
	}
	return fingerprint(base)
}

// All watch computations use the local overlay and never publish it.
func (n *node) watchRow(id string, s Subscription) watchRow {
	row := watchRow{Subscription: s, ID: id}
	peer := n.peers[s.Peer]
	have := mergeEpisodes(n.own.Episodes[id], n.arrivals[id])
	switch {
	case s.Scope == "" || s.Scope != n.watchScope(id, s):
		row.Status = "来源、目录或偏好已变化，请重新保存"
	case !n.cfg.prefs.IndexEpisodes || n.own.Titles[id].ID != id || peer.Titles[id].ID != id || len(n.own.Episodes[id]) == 0 || len(have) == 0 || len(peer.Episodes[id]) == 0:
		row.Status = "等待双方的单集索引"
	case n.own.episodeError != "" || stale(n.own) || stale(peer) || n.own.Updating || peer.Updating || n.status[n.cfg.Name] != "" || n.status[s.Peer] != "" || n.missed.Load():
		row.Status = "等待片单刷新"
	default:
		row.Gaps = diffEpisodes(have, peer.Episodes[id])
		switch {
		case len(row.Gaps) == 0:
			row.Status = "已追平"
		case s.Mode == "notify":
			row.Status = "有新集"
		case !peer.Offers[id] || n.receiver == nil || !browseDir(n.cfg.Destinations[s.Target]):
			row.Status = "等待文件授权或接收设置"
		default:
			row.Ready = true
			row.Status = "待确认"
			if s.Mode == "auto" {
				row.Status = "下次同步时检查"
				if len(diffReserved(row.Gaps, s.Reserved)) == 0 {
					row.Status = "已提交，请查看转存记录"
				}
			}
		}
	}
	return row
}
func diffReserved(gaps, used []int) []int {
	var out []int
	for _, ep := range gaps {
		if _, ok := slices.BinarySearch(used, ep); !ok {
			out = append(out, ep)
		}
	}
	return out
}
func (n *node) watchView(query string) watchView {
	v := watchView{Query: strings.TrimSpace(query)}
	v.Current = n.cfg.prefs.Watches[v.Query]
	for name, p := range n.cfg.Peers {
		if p.URL != "" {
			v.Peers = append(v.Peers, name)
		}
	}
	sortPeers(v.Peers, n.cfg.prefs.Rule.Priority)
	for id, s := range n.cfg.prefs.Watches {
		v.Rows = append(v.Rows, n.watchRow(id, s))
	}
	slices.SortFunc(v.Rows, func(a, b watchRow) int { return strings.Compare(a.ID, b.ID) })
	if v.Query == "" {
		return v
	}
	term := strings.ToLower(v.Query)
	for id, title := range n.own.Titles {
		if strings.HasPrefix(id, "tv/") && (strings.Contains(strings.ToLower(title.Name), term) || term == id || term == strings.TrimPrefix(id, "tv/")) {
			v.Titles = append(v.Titles, title)

		}
	}
	slices.SortFunc(v.Titles, func(a, b Title) int { return strings.Compare(a.ID, b.ID) })
	v.Titles = v.Titles[:min(50, len(v.Titles))]
	return v
}
func (n *node) saveWatch(f url.Values) error {
	id, op := f.Get("id"), f.Get("op")
	if !validID.MatchString(id) {
		return invalid
	}
	p := n.cfg.prefs
	p.Watches = maps.Clone(p.Watches)
	p.Hidden = maps.Clone(p.Hidden)
	if p.Watches == nil {
		p.Watches = map[string]Subscription{}
	}
	if p.Hidden == nil {
		p.Hidden = map[string]string{}
	}
	switch op {
	case "unhide":
		delete(p.Hidden, id)
	case "remove":
		delete(p.Watches, id)
	case "hide":
		title := n.peers[f.Get("peer")].Titles[id]
		if title.Name == "" {
			return errors.New("片单已变化，请刷新")
		}
		if _, ok := p.Watches[id]; ok {
			return errors.New("请先取消这部剧的订阅")
		}
		p.Hidden[id] = title.Name
	case "save":
		if f.Get("key") != p.Watches[id].Key {
			return errors.New("订阅已变化，请点「重新设置」后再保存")
		}
		if !strings.HasPrefix(id, "tv/") || !p.IndexEpisodes || len(n.own.Episodes[id]) == 0 {
			return errors.New("请开启按单集比对，并选择本机已索引单集的剧集")
		}
		s := Subscription{Key: key(), Name: n.own.Titles[id].Name, Mode: f.Get("mode"), Peer: f.Get("peer"), Target: f.Get("target"), Quality: f.Get("quality")}
		if peer := n.cfg.Peers[s.Peer]; peer == nil || peer.URL == "" || s.Name == "" || !slices.Contains([]string{"notify", "confirm", "auto"}, s.Mode) || !slices.Contains([]string{"", "4K", "1080p", "720p", "未知"}, s.Quality) {
			return errors.New("请核对剧集、来源和画质")
		}
		if s.Mode != "notify" && (!browseDir(p.Dirs[s.Target]) || n.receiver == nil) {
			return errors.New("转存订阅需要选择可用的接收目录")
		}
		if s.Mode == "auto" && !f.Has("consent") {
			return errors.New("请确认允许自动转存")
		}
		s.Scope = n.watchScope(id, s)
		s.Reserved = p.Watches[id].Reserved
		p.Watches[id] = s
		delete(p.Hidden, id)
	default:
		return invalid
	}
	return n.cfg.saveProfile(p)
}
func (n *node) watchAction(w http.ResponseWriter, r *http.Request) {
	f := r.PostForm
	n.mu.Lock()
	var err error
	if f.Get("op") == "queue" {
		id := f.Get("id")
		s := n.cfg.prefs.Watches[id]
		if s.Key == "" || s.Key != f.Get("key") || s.Mode != "confirm" {
			err = errors.New("订阅已变化，请刷新")
		} else {
			err = n.queueWatch(id, s)
		}
	} else {
		err = n.saveWatch(f)
	}
	n.mu.Unlock()
	if err != nil {
		result(w, err.Error())
		return
	}
	switch f.Get("op") {
	case "hide":
		w.Header().Set("HX-Trigger", `{"catalogChanged":{},"workHidden":{"id":"`+f.Get("id")+`"}}`)
		result(w, "已忽略，可在「设置 → 追剧」恢复")
	case "queue":
		w.Header().Set("HX-Redirect", "/tasks")
	default:
		w.Header().Set("HX-Redirect", "/settings#watch")
	}
}

// Called with n.mu held. Reserve before queueing so even a crash, an
// indeterminate upload, or clearing history cannot auto-replay an episode.
func (n *node) queueWatch(id string, s Subscription) error {
	row := n.watchRow(id, s)
	if !row.Ready {
		return errors.New(row.Status)
	}
	peer := n.peers[s.Peer]
	var libs []Library
	for _, b := range n.peers {
		libs = append(libs, b)
	}
	if yearConflict(n.own, libs, id) {
		return errors.New("年份冲突，请核对片单")
	}
	gaps := row.Gaps
	if s.Mode == "auto" {
		gaps = diffReserved(gaps, s.Reserved)
	}
	if len(gaps) == 0 {
		return nil
	}
	if s.Mode == "confirm" && n.tasks.pending()[id] != "" {
		return errors.New("已有执行中或待入库的任务")
	}
	old := n.cfg.prefs
	p := old
	if s.Mode == "auto" {
		p.Watches = maps.Clone(old.Watches)
		s.Reserved = slices.Concat(s.Reserved, gaps)
		slices.Sort(s.Reserved)
		p.Watches[id] = s
		if err := n.cfg.saveProfile(p); err != nil {
			return err
		}
	}
	rule := p.Rule
	rule.Best = true
	scope := fingerprint([]any{n.receiverVersion, n.binding(localSource), id, policyID(s.Peer, n.cfg.Peers[s.Peer]), peer.Titles[id].Year})
	item := Work{ID: id, Name: peer.Titles[id].Name, Peer: s.Peer, Label: s.Target, Dir: p.Dirs[s.Target], QueueScope: scope, Quality: s.Quality, Rule: rule, WatchKey: s.Key, Only: gaps}
	err := n.enqueue(Job{Key: key(), Created: time.Now(), State: "排队中", Works: []Work{item}})
	if err != nil && s.Mode == "auto" {
		if e := n.cfg.saveProfile(old); e != nil {
			return e
		}
	}
	return err
}
func (n *node) dispatchWatches(synced map[string]*Peer) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.cfg.prefs.Watches) == 0 {
		return
	}
	pending := n.tasks.pending()
	for id, s := range n.cfg.prefs.Watches {
		if s.Mode != "auto" || n.lifetime().Err() != nil || synced[s.Peer] == nil || synced[s.Peer] != n.cfg.Peers[s.Peer] || n.status[s.Peer] != "" {
			continue
		}
		if pending[id] != "" {
			continue
		}
		if err := n.queueWatch(id, s); err != nil && n.watchRow(id, s).Ready {
			n.changes.watchNote = fmt.Sprintf("追剧 · %s", err)
		}
	}
}
func (n *node) watchValid(w *Work) bool {
	if w.WatchKey == "" {
		return true
	}
	s := n.cfg.prefs.Watches[w.ID]
	return (s.Mode == "confirm" || s.Mode == "auto") && s.Key == w.WatchKey && s.Peer == w.Peer && s.Target == w.Label && s.Scope == n.watchScope(w.ID, s) && len(w.Only) > 0 && n.watchRow(w.ID, s).Ready
}
