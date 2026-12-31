package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

var errUnchanged = errors.New("片单未变化")

type scanProgress struct {
	ID          string
	Stopped     bool
	Stage       string
	Done, Total int
}

func stageLabel(kind string) string {
	switch kind {
	case "Movie":
		return "电影"
	case "Series":
		return "剧集"
	case "Episode":
		return "季集编号"
	}
	return "同步片单"
}

// When two nodes start at different times, retry waiting peers independently
// of the slow local inventory. Conditional GETs do not refill unchanged lists.
func (n *node) watchPeers() {
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-n.lifetime().Done():
			return
		case <-tick.C:
			n.pollPeers(true)
		}
	}
}
func (n *node) pollPeers(waitingOnly bool) {
	n.mu.RLock()
	if n.cfg.prefs.Minutes == 0 || !n.cfg.catalogReady() || n.refreshCancel != nil || n.lifetime().Err() != nil {
		n.mu.RUnlock()
		return
	}
	todo := map[string]*Peer{}
	for name, p := range n.cfg.Peers {
		b := n.peers[name]
		if p.URL != "" && (b.Updating || len(b.Titles) == 0 && !b.STRM || !waitingOnly) {
			todo[name] = p
		}
	}
	n.mu.RUnlock()
	for name, p := range todo {
		n.mu.RLock()
		if n.cfg.prefs.Minutes == 0 || !n.cfg.catalogReady() || n.refreshCancel != nil || n.lifetime().Err() != nil {
			n.mu.RUnlock()
			return
		}
		before, issue := n.peers[name].etag, n.status[name]
		n.mu.RUnlock()
		ctx, cancel := context.WithTimeout(n.lifetime(), 35*time.Second)
		n.fetchPeer(ctx, name, p)
		if ctx.Err() == nil {
			n.dispatchWatches(map[string]*Peer{name: p})
		}
		cancel()
		n.mu.RLock()
		changed := before != n.peers[name].etag || issue != n.status[name]
		n.mu.RUnlock()
		if changed {
			n.updateChanges()
		}
	}
}

type Counts struct{ Movies, TV int }

func (c *Counts) add(id string) {
	if strings.HasPrefix(id, "tv/") {
		c.TV++
	} else {
		c.Movies++
	}
}

type Comparison struct {
	Name                                                         string
	Local, Other, Common, Mine, Theirs                           Counts
	Episodes                                                     bool
	GapShows, GapEpisodes, TheirShows, TheirEpisodes, Comparable int
}

func compareLibraries(name string, own, peer Library) Comparison {
	c := Comparison{Name: name, Episodes: len(own.Episodes) > 0 && len(peer.Episodes) > 0}
	for id := range own.Titles {
		c.Local.add(id)
		if _, ok := peer.Titles[id]; !ok {
			c.Theirs.add(id)
			continue
		}
		c.Common.add(id)
		if !c.Episodes {
			continue
		}
		a, b := own.Episodes[id], peer.Episodes[id]
		if len(a) == 0 || len(b) == 0 {
			continue
		}
		c.Comparable++
		if m := len(diffEpisodes(a, b)); m > 0 {
			c.GapShows++
			c.GapEpisodes += m
		}
		if m := len(diffEpisodes(b, a)); m > 0 {
			c.TheirShows++
			c.TheirEpisodes += m
		}
	}
	for id := range peer.Titles {
		c.Other.add(id)
		if _, ok := own.Titles[id]; !ok {
			c.Mine.add(id)
		}
	}
	return c
}

type SyncView struct {
	Scan    scanProgress
	Waiting []string
	Version string
	Poll    bool
	Manual  bool
}

func (n *node) syncView() SyncView {
	v := SyncView{Scan: n.progress, Poll: n.refreshCancel != nil, Manual: n.cfg.prefs.Minutes == 0}
	rev := map[string]string{}
	for name, p := range n.cfg.Peers {
		if p.URL == "" {
			continue
		}
		b := n.peers[name]
		rev[name] = fmt.Sprint(b.Updated.UnixNano(), b.etag, n.status[name])
		if v.Manual {
			continue
		}
		if b.Updating {
			v.Waiting = append(v.Waiting, name+" 正在更新片单或文件索引")
		} else if len(b.Titles) == 0 && !b.STRM {
			label := name + " 正在同步片单"
			if n.status[name] == peerUnconfigured.Error() {
				label = name + " 尚未配置片库"
			}
			if msg := n.status[name]; msg != "" && msg != peerUnconfigured.Error() && msg != peerNotReady.Error() {
				label = name + " 等待重连"
			}
			v.Waiting = append(v.Waiting, label)
		}
	}
	sort.Strings(v.Waiting)
	v.Poll = v.Poll || len(v.Waiting) > 0
	v.Version = fingerprint([]any{rev, n.arrivalVersion, n.missed.Load(), n.own.Updated, n.status[n.cfg.Name], n.progress.ID, n.progress.Stopped, n.cfg.catalogReady(), v.Manual})
	return v
}

type catalogStatus struct {
	Scan                      scanProgress
	Issue, EpisodeError       string
	Titles, Skipped, Abnormal int
	Updated                   time.Time
}

func (n *node) syncStatus(w http.ResponseWriter, r *http.Request) {
	n.mu.RLock()
	if r.URL.Query().Get("scope") == "1" {
		v := catalogStatus{Scan: n.progress, Issue: n.status[n.cfg.Name], EpisodeError: n.own.episodeError,
			Titles: len(n.own.Titles), Skipped: n.own.skipped, Abnormal: n.own.abnormal, Updated: n.own.Updated}
		n.mu.RUnlock()
		render(w, "catalogStatus", v)
		return
	}
	v := n.syncView()
	n.mu.RUnlock()
	if r.URL.Query().Get("version") != v.Version {
		w.Header().Set("HX-Trigger", "catalogChanged")
	} else if !v.Poll {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	render(w, "syncState", v)
}
