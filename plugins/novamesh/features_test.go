package main

import (
	"encoding/json"
	"github.com/Mzxya/novaemby-plugins/sdk"
	"net/http"
	"net/url"
	"slices"
	"testing"
)

func TestCatalogBoundary(t *testing.T) {
	app, _, _ := sharingApp(t)
	n := app.n
	f := url.Values{"peer": {"bob"}, "policyKey": {n.policyKey("bob")}, "visibility": {"selected"}, "catalogLibrary": {"films"}, "fileLibrary": {"films"}, "posters": {"on"}}
	adminRequest(t, app, "/share/policy", f)
	waitForCatalog(t, n)
	get := func(route string, want int) []byte {
		u, _ := url.Parse(route)
		h := http.Header{}
		h.Set("X-NovaMesh-Token", n.cfg.Peers["bob"].grant)
		r := app.serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + u.Path, Query: u.Query(), Header: h})
		if r.Status != want {
			t.Fatalf("%s got %d, %s", route, r.Status, r.Body)
		}
		return r.Body
	}
	var l Library
	if err := json.Unmarshal(get("/v1/catalog", 200), &l); err != nil || len(l.Titles) != 2 || !l.Offers["movie/11"] || l.Titles["movie/22"].ID != "" {
		t.Fatal(l, err)
	}
	get("/v1/poster?id=movie/22", 404)
	get("/v1/manifest?id=movie/22", 404)
	db, err := n.catalog.read(localSource)
	if err != nil || db.parts["private"]["movie/22"] == nil || db.parts["films"]["movie/11"] == nil {
		t.Fatal(err, db.parts)
	}
	p := n.cfg.policy("bob")
	p.Episodes = true
	db.parts["private"]["tv/33"] = &catalogPart{Title: Title{ID: "tv/33", Name: "private"}, Paths: []string{"/secret"}, Item: "99", Episodes: []int{1002}}
	db.parts["films"]["tv/33"].Episodes = []int{1001}
	view := p.project(db, n.cfg.prefs.LibraryIDs, "tv/33")
	if !slices.Equal(view.Episodes["tv/33"], []int{1001}) || view.itemIDs["tv/33"] != "4" || slices.Contains(view.paths["tv/33"], "/secret") || view.Titles["tv/33"].Name == "private" {
		t.Fatal(view)
	}
	f.Set("policyKey", n.policyKey("bob"))
	f.Set("fileLibrary", "private")
	if err := n.saveFriendPolicy("bob", f); err == nil {
		t.Fatal("file grant outside visible scope")
	}
	f.Del("fileLibrary")
	f.Del("catalogLibrary")
	adminRequest(t, app, "/share/policy", f)
	get("/v1/catalog", 503)
	if n.cfg.policy("carol").Restricted {
		t.Fatal("unrelated peer affected")
	}
}

func TestMemoReuseOnlyOnStableScheduledScan(t *testing.T) {
	a, _ := pairNodes(t)
	h := &testCatalog{}
	a.hostCatalog = sdkCatalog{h}
	a.cfg.prefs.IndexEpisodes = true
	a.cfg.prefs.CacheEpisodes = true
	run := func(scheduled bool, want int) {
		_, episodes := a.catalogReaders(scheduled)
		var got catalogItem
		if err := episodes(t.Context(), "Episode", nil, func(x catalogItem) { got = x }); err != nil || h.details != want || got.Episode != 3 || got.Path != "/private/season/S01E03.mkv" {
			t.Fatal(err, h.details, got)
		}
	}
	run(false, 1)
	run(true, 1)
	a.memo.invalidate("12")
	run(true, 2)
	run(false, 3)
	a.missed.Store(true)
	run(true, 4)
}
