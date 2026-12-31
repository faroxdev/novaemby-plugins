package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

type eventCatalog struct {
	*testCatalog
	items map[string]*sdk.Item
	reads map[string]int
}

func (h *eventCatalog) Item(_ context.Context, id string) (*sdk.Item, error) {
	h.reads[id]++
	if item := h.items[id]; item != nil {
		return item, nil
	}
	return nil, sdk.ErrNotFound
}

func TestIncrementalArrivals(t *testing.T) {
	a, b := pairNodes(t)
	d := fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	a.own.Episodes["tv/30"] = []int{1001, 1002, 1003, 1004, 1005}
	for _, ep := range []int{2, 4, 5} {
		d.tree["/网盘/剧集"] = append(d.tree["/网盘/剧集"], fixtureEntry(Video{fmt.Sprintf("剧.S01E%02d.mkv", ep), 11, file.SHA1}))
	}
	testShares(a, "bob", map[string]string{"tv/30": "/网盘/剧集"})
	b.cfg.prefs.IndexEpisodes = true
	b.cfg.prefs.Minutes = 0
	a.own.Offers = map[string]bool{"tv/30": true}
	if err := b.openCatalog(); err != nil {
		t.Fatal(err)
	}
	defer b.catalog.db.Close()
	if err := b.indexSnapshot(localSource, b.own); err != nil {
		t.Fatal(err)
	}
	if err := b.indexSnapshot("alice", a.own); err != nil {
		t.Fatal(err)
	}
	b.peers["alice"] = a.own
	h := &eventCatalog{testCatalog: &testCatalog{match: "matched"}, reads: map[string]int{}, items: map[string]*sdk.Item{
		"1": {ID: "1", LibraryID: "7", Type: "Movie", ProviderIDs: map[string]string{"TmDb": "11"}},
		"2": {ID: "2", LibraryID: "7", Type: "Series", ProviderIDs: map[string]string{"Tmdb": "30"}},
		"3": {ID: "3", LibraryID: "7", Type: "Episode", SeriesID: "2", SeasonNumber: new(1), EpisodeNumber: new(2)},
		"4": {ID: "4", LibraryID: "7", Type: "Episode", SeriesID: "2", SeasonNumber: new(1), EpisodeNumber: new(4)},
		"5": {ID: "5", LibraryID: "7", Type: "Episode", SeriesID: "2", SeasonNumber: new(1), EpisodeNumber: new(5), EpisodeNumberEnd: new(6)},
		"6": {ID: "6", LibraryID: "8", Type: "Movie", ProviderIDs: map[string]string{"Tmdb": "81"}},
	}}
	b.hostCatalog = sdkCatalog{h}
	app := &meshApp{n: b, items: make(chan itemEvent, 16), dirty: make(chan struct{}, 1)}
	event := func(i int, lib string) {
		app.changed(nil, sdk.Event{Name: "metadata.item_ready", Data: json.RawMessage(fmt.Sprintf(`{"LibraryID":%s,"ItemID":"%d"}`, lib, i))})
	}
	drain := func() {
		group := map[[2]string]itemEvent{}
		for len(app.items) > 0 {
			e := <-app.items
			group[[2]string{e.library, e.item}] = e
		}
		if !app.applyItems(t.Context(), group) {
			t.Fatal("unexpected scan")
		}
	}
	page := func() Page { return b.page(httptest.NewRequest("GET", "/", nil)) }
	if page().Total != 3 {
		t.Fatal("expected two movies and a show")
	}
	j := Job{Key: "test", State: "待入库", Created: time.Now(), Works: []Work{{ID: "movie/11"}, {ID: "tv/30", Files: []TaskFile{{Video: Video{Name: "剧.S01E02.mkv"}}, {Video: Video{Name: "剧.S01E04.mkv"}}}}}}
	if err := b.tasks.update(j); err != nil {
		t.Fatal(err)
	}
	before, stamp := b.syncView().Version, b.own.Updated
	event(6, "8")
	if len(app.items) != 0 {
		t.Fatal("ignored foreign library")
	}
	event(1, "7")
	event(1, "7")
	event(3, "7")
	event(5, "7")
	drain()
	if h.calls != 0 || h.reads["1"] != 1 || len(app.dirty) > 0 || !b.own.Updated.Equal(stamp) || b.syncView().Version == before {
		t.Fatal("unexpected rescan or missing version change")
	}
	if p := page(); p.Total != 2 || p.Pairs[0].GapEpisodes != 2 || p.Pairs[0].Mine.Movies != 1 || b.tasks.list["test"].State != "待入库" {
		t.Fatal("premature completion", p.Pairs)
	}
	if _, err := b.plan(t.Context(), "movie/11", "alice"); err == nil {
		t.Fatal("stale selection was not blocked")
	}
	event(4, "7")
	drain()
	if b.tasks.list["test"].State != "已入库" || !slices.Equal(b.arrivals["tv/30"], []int{1002, 1004}) {
		t.Fatal(b.tasks.list["test"].State, b.arrivals)
	}
	if len(b.own.Titles) != 2 || b.own.Titles["movie/11"].ID != "" || !slices.Equal(b.own.Episodes["tv/30"], []int{1001, 1003}) {
		t.Fatal("arrival modified the shared snapshot")
	}
	if v, err := b.plan(t.Context(), "tv/30", "alice"); err != nil || len(v.Files) != 1 || !strings.Contains(v.Files[0].Name, "E05") {
		t.Fatal(v.Files, err)
	}
	rev := b.arrivalVersion
	event(1, "7")
	drain()
	if b.arrivalVersion != rev {
		t.Fatal("duplicate changed version")
	}
	restored := &node{cfg: b.cfg, peers: map[string]Library{}}
	if err := restored.openCatalog(); err != nil {
		t.Fatal(err)
	}
	defer restored.catalog.db.Close()
	if restored.comparison("alice").GapEpisodes != 1 || restored.comparison("alice").Mine.Movies != 1 {
		t.Fatal("restart lost arrivals")
	}
	app.changed(nil, sdk.Event{Name: "library.items_deleted", Data: json.RawMessage(`{"LibraryID":"7","Items":[{"ID":"1"}]}`)})
	drain()
	if page().Total != 3 {
		t.Fatal("deleted movie hidden")
	}
	b.cfg.prefs.Minutes = 60
	event(6, "7")
	app.changed(nil, sdk.Event{Name: "library.scan_finished", Data: json.RawMessage(`{"LibraryID":"7","Added":3,"Removed":0}`)})
	drain()
	if len(app.dirty) > 0 || h.calls != 0 || page().Total != 3 || !b.missed.Load() {
		t.Fatal("foreign host response accepted or full scan queued")
	}
	if err := b.indexSnapshot(localSource, b.own); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := b.catalog.db.QueryRow("SELECT count(*) FROM local_receipts").Scan(&count); err != nil || count != 0 || len(b.arrivals) > 0 {
		t.Fatal("snapshot replacement left stale arrivals", err)
	}
}
