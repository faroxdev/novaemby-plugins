package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestCatalogIndexAndRestore(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	open := func(n *node) {
		t.Helper()
		if err := n.openCatalog(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.catalog.db.Close() })
	}
	open(a)
	b.own.Titles["movie/30"] = Title{"movie/30", "另一个故事", 2026}
	a.own.itemIDs = map[string]string{"tv/30": "only-here"}
	b.own.itemIDs = map[string]string{"tv/30": "not-here"}
	b.own.Posters = true
	b.own.paths = map[string][]string{"tv/30": {"/private"}}
	if err := a.indexSnapshot(localSource, a.own); err != nil {
		t.Fatal(err)
	}
	if err := a.indexSnapshot("bob", b.own); err != nil {
		t.Fatal(err)
	}
	m := a.comparison("bob")
	if m.Mine.Movies != 2 || m.Theirs.Movies != 2 || m.Common.TV != 1 || m.Common.Movies != 0 || m.Comparable != 1 || !reflect.DeepEqual(m.Need["tv/30"], []int{1003}) || !reflect.DeepEqual(m.Give["tv/30"], []int{1002, 2001}) {
		t.Fatalf("comparison %+v", m)
	}
	b.own.Titles["movie/x"] = Title{}
	if err := a.indexSnapshot("bob", b.own); err == nil {
		t.Fatal("bad replacement accepted")
	}
	if err := a.catalog.db.Close(); err != nil {
		t.Fatal(err)
	}
	restored := &node{cfg: a.cfg, peers: map[string]Library{}}
	open(restored)
	if restored.own.itemIDs["tv/30"] != "only-here" || len(restored.peers["bob"].itemIDs) != 0 || !restored.peers["bob"].Posters || !reflect.DeepEqual(m, restored.comparison("bob")) || !reflect.DeepEqual(restored.own.paths, a.own.paths) || len(restored.peers["bob"].paths) != 0 {
		t.Fatal("restore failed or leaked remote paths")
	}
	peer := restored.peers["bob"]
	peer.Posters = false
	if err := restored.indexSnapshot("bob", peer); err != nil {
		t.Fatal(err)
	}
	if updated, err := restored.catalog.read("bob"); err != nil || updated.Posters {
		t.Fatal("revoked poster access restored", err)
	}
	restored.catalog.db.Close()
	rotated := &node{cfg: a.cfg, peers: map[string]Library{}}
	rotated.cfg.hostID = "different-server"
	open(rotated)
	if len(rotated.own.Titles) != 0 || len(rotated.matches) != 0 {
		t.Fatal("stale account cache")
	}
}
func TestCatalogConditionalSync(t *testing.T) {
	a, b := pairNodes(t)
	d := fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	if err := a.openCatalog(); err != nil {
		t.Fatal(err)
	}
	defer a.catalog.db.Close()
	local := a.own
	a.own = Library{}
	a.cfg.prefs.Minutes = 0
	a.pollPeers(false)
	if len(a.peers["bob"].Titles) != 0 || a.syncView().Poll {
		t.Fatal("manual mode must not poll an empty peer")
	}
	a.cfg.prefs.Minutes = 60
	a.pollPeers(false)
	tag := a.peers["bob"].etag
	if tag == "" || len(a.peers["bob"].Episodes) > 0 {
		t.Fatal("unexpected peer response", a.status)
	}
	a.own = local
	if err := a.indexSnapshot(localSource, a.own); err != nil {
		t.Fatal(err)
	}
	if m := a.comparison("bob"); m.Episodes || m.Mine.Movies != 1 || m.Theirs.Movies != 2 {
		t.Fatalf("unexpected result %+v", m)
	}
	check := Library{etag: tag}
	if err := remote(context.Background(), a.cfg.Peers["bob"], "/v1/catalog", &check); err != errUnchanged {
		t.Fatal("expected unchanged", err)
	}
	b.mu.Lock()
	b.own.Updated = b.own.Updated.Add(time.Second)
	updated := b.own.Updated
	b.mu.Unlock()
	a.pollPeers(true)
	if a.peers["bob"].Updated.Equal(updated) {
		t.Fatal("automatic retry should skip a ready peer")
	}
	a.pollPeers(false)
	restored, err := a.catalog.read("bob")
	if err != nil || !updated.Equal(restored.Updated) || a.peers["bob"].etag != tag || !a.peers["bob"].Updated.Equal(updated) {
		t.Fatal("unchanged content did not refresh timestamp", err)
	}
	b.mu.Lock()
	b.own.Updating = true
	b.mu.Unlock()
	a.pollPeers(false)
	if !a.peers["bob"].Updating || a.peers["bob"].etag == tag {
		t.Fatal("didn't publish sync status")
	}
	s := sampleSource(context.Background(), d, a.cfg.prefs, a.own, "movie/11")
	if !s.Valid || s.Hashes != 1 || d.calls > 0 {
		t.Fatalf("source %+v", s)
	}
	if dir, _ := probeDir(Profile{Roots: []string{"/a/电影", "/b/电影"}}, "/media/电影/星港"); dir != "" {
		t.Fatal("ambiguous root")
	}
}

func TestEpisodeRanges(t *testing.T) {
	s := Source{Missing: []int{1001, 1002, 1004, 2001, 2002, 2003, 2009, 2011, 2015, 2017}}
	expected := []string{"S01 E01–02", "S01 E04", "S02 E01–03", "S02 E09", "S02 E11", "S02 E15", "S02 E17"}
	if !reflect.DeepEqual(s.Ranges(), expected) {
		t.Fatalf("ranges %v", s.Ranges())
	}
}

// Measure an ordinary first page independently from SDK and SQLite latency.
func BenchmarkDifferencePage(b *testing.B) {
	for _, friends := range []int{1, 3} {
		b.Run(fmt.Sprintf("%d-peers", friends), func(b *testing.B) {
			n := node{catalog: catalogStore{db: &sql.DB{}}, matches: map[string]pairResult{}, peers: map[string]Library{}, cfg: Config{Peers: map[string]*Peer{}}}
			n.own = Library{Updated: time.Now(), Titles: Book{"tv/1": {"tv/1", "剧", 2026}}}
			for i := range friends {
				name := fmt.Sprint("peer", i)
				n.cfg.Peers[name] = &Peer{Endpoint: Endpoint{URL: "https://example.org/novamesh"}}
				book, need := Book{}, map[string][]int{}
				for k := 1; k <= 24000; k++ {
					id := fmt.Sprintf("movie/%d", k+i*12000)
					book[id] = Title{id, "测试电影", 1980 + k%46}
					need[id] = nil
				}
				n.peers[name] = Library{Updated: time.Now(), Titles: book}
				n.matches[name] = pairResult{Need: need}
			}
			r := httptest.NewRequest("GET", "/", nil)
			b.ReportAllocs()
			for b.Loop() {
				p := n.page(r)
				if p.Total != 12000*(friends+1) || len(p.Rows) != 30 {
					b.Fatal(p.Total)
				}
			}
		})
	}
}

func TestDifferenceFiltersAndPagination(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	a.cfg.Peers["carol"] = &Peer{Endpoint: Endpoint{URL: "https://carol.example/novamesh"}}
	a.peers["carol"] = Library{Updated: time.Now(), Titles: Book{
		"movie/22": {"movie/22", "本地示例", 2021},
		"movie/23": {"movie/23", "Conflict", 2021},
	}, Offers: map[string]bool{"movie/22": true, "movie/23": true}, Quality: map[string]string{"movie/22": "4K / 1080p"}, Posters: true}
	b.own.Titles["movie/23"] = Title{"movie/23", "Conflict", 2026}
	for i := 100; i < 130; i++ {
		id := fmt.Sprintf("movie/%d", i)
		b.own.Titles[id] = Title{id, "Chapter", 2020}
	}
	a.peers["bob"] = b.own
	page := func(query string) Page { return a.page(httptest.NewRequest("GET", "/?"+query, nil)) }
	p := page("")
	if p.Total != 33 || p.Multi != 2 || p.Pages != 2 || len(p.Rows) != 30 || p.Rows[0].ID != "movie/23" || !p.Rows[0].Conflict || !p.CanBatch || len(p.Rows[1].PosterPeers) == 0 || p.Rows[1].PosterPeers[0] != "carol" {
		t.Fatal("multi-peer summary")
	}
	if p = page("type=movie&filter=ready"); p.Total != 1 || p.Rows[0].ID != "movie/22" || len(p.Rows[0].Sources) != 2 {
		t.Fatal("ready filter or deduplication")
	}
	if p = page("quality=4K"); p.Total != 1 || len(p.Rows[0].Sources) != 1 || p.Rows[0].Sources[0].Name != "carol" {
		t.Fatal("resolution filter")
	}
	if p = page("filter=episodes"); p.Total != 1 || p.Rows[0].ID != "tv/30" || p.Rows[0].Sources[0].Missing[0] != 1003 {
		t.Fatal("episode filter")
	}
	if p = page("q=chAPter&type=movie"); p.Total != 30 || p.Pages != 1 {
		t.Fatal("name filter")
	}
	if p = page("page=999"); p.PageNo != 2 || len(p.Rows) != 3 || p.Rows[2].ID != "movie/129" {
		t.Fatal("last page")
	}
	w := httptest.NewRecorder()
	a.routes().ServeHTTP(w, httptest.NewRequest("GET", "/?view=give&peer=bob", nil))
	if w.Code != 303 || w.Header().Get("Location") != "/friends#permissions-bob" {
		t.Fatal(w.Code, w.Header())
	}
}
