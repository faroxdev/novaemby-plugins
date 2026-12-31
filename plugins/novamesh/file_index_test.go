package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMigrateLocalFileIndex(t *testing.T) {
	a, _, _ := sharingApp(t)
	n := a.n
	legacy := map[string][]mediaFile{"movie/11": {{"films", "/115/media/A.strm"}, {"private", "/115/media/B.strm"}}}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = n.catalog.db.Exec("INSERT INTO local_files VALUES (?,?)", localSource, string(raw)); err != nil {
		t.Fatal(err)
	}
	if err = n.catalog.migrateFiles(); err != nil {
		t.Fatal(err)
	}
	if err = n.catalog.migrateFiles(); err != nil {
		t.Fatal("second start", err)
	}
	l, err := n.catalog.read(localSource)
	if err != nil {
		t.Fatal(err)
	}
	access := fileAccess{n.cfg.prefs, []string{"films"}}
	if !access.offers(l.fileDirs["movie/11"]) {
		t.Fatal("lost offer")
	}
	files, err := n.catalog.titleFiles(t.Context(), l.Updated, "movie/11", access)
	if err != nil || !slices.Equal(files, legacy["movie/11"][:1]) {
		t.Fatal(files, err)
	}
	if stale, err := n.catalog.titleFiles(t.Context(), l.Updated.Add(time.Second), "movie/11", access); err != nil || len(stale) != 0 {
		t.Fatal("mixed snapshots", stale, err)
	}
	if err = n.catalog.drop(localSource); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"local_files", "local_file_paths"} {
		var count int
		if err := n.catalog.db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 0 {
			t.Fatal("stale files", count, err)
		}
	}
}

func TestFileIndexBatchesAndFailedReplacement(t *testing.T) {
	a, _, _ := sharingApp(t)
	n := a.n
	build := func(suffix string) Library {
		s := fileStage{db: n.catalog.db}
		t.Cleanup(s.close)
		l := Library{Titles: Book{"tv/33": {"tv/33", "Title", 2025}}, Updated: time.Now(), fileDirs: map[string][]mediaDir{}}
		for i := range 450 {
			item := catalogItem{Path: fmt.Sprintf("/115/media/show/%s-%d.mkv", suffix, i), IndexFiles: true, LibraryID: "films"}
			item.Versions = []string{item.Path}
			s.add(&l, "tv/33", item)
		}
		if err := s.finish(&l); err != nil {
			t.Fatal(err)
		}
		if len(l.fileDirs["tv/33"]) != 1 {
			t.Fatal("retained episode paths")
		}
		l.versionCatalog()
		return l
	}
	first := build("old")
	if err := n.persistOwn(first); err != nil {
		t.Fatal(err)
	}
	n.own = first
	next := build("new")
	if _, err := n.catalog.db.Exec("CREATE TRIGGER deny_files BEFORE INSERT ON local_file_paths BEGIN SELECT RAISE(ABORT,'simulated write failure'); END"); err != nil {
		t.Fatal(err)
	}
	if err := n.persistOwn(next); err == nil {
		t.Fatal("failed rewrite went undetected")
	}
	got, err := n.catalog.titleFiles(t.Context(), first.Updated, "tv/33", fileAccess{n.cfg.prefs, []string{"films"}})
	if err != nil || len(got) != 450 || !strings.Contains(got[0].Path, "old-") {
		t.Fatal("lost prior snapshot", len(got), err)
	}
}

type stagedCatalog struct {
	nativeCatalog
	path             string
	started, release chan struct{}
}

func (s stagedCatalog) reader(_ []string, granted []string) catalogBrowse {
	return func(ctx context.Context, kind string, _ scanReport, visit func(catalogItem)) error {
		if kind == "Movie" {
			close(s.started)
			select {
			case <-s.release:
			case <-ctx.Done():
				return ctx.Err()
			}
			visit(catalogItem{ID: "23", TMDB: "11", Name: "Movie", Year: 2025, Path: s.path, LibraryID: "7", IndexFiles: slices.Contains(granted, "7")})
		}
		return nil
	}
}

// The sender granted access before a crash. The receiver has a cached,
// unoffered title, and both sides use manual sync. Exercise the real HTTP
// catalog, dashboard, preview and revocation checks across two hosts.
func TestRepairLibraryGrantAndPreview(t *testing.T) {
	sender, receiver := pairNodes(t)
	drive := fixtureNode(t, sender, receiver)
	fixtureNode(t, receiver, sender)
	sender.cfg.Peers["bob"].URL = ""
	sender.cfg.prefs.Minutes, receiver.cfg.prefs.Minutes = 0, 0
	if err := sender.openCatalog(); err != nil {
		t.Fatal(err)
	}
	defer sender.catalog.db.Close()
	if err := sender.indexSnapshot(localSource, sender.own); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "local.strm")
	if err := os.WriteFile(file, []byte("https://host.invalid/网盘/电影/星港来信 (2025)/星港来信.2025.1080p.mkv?private=1"), 0600); err != nil {
		t.Fatal(err)
	}
	c := stagedCatalog{path: file, started: make(chan struct{}), release: make(chan struct{})}
	sender.hostCatalog = c
	receiver.receiver = drive
	old := Policy{FileLibraries: []string{"7"}, FileScope: sender.cfg.fileScope()}
	if err := sender.cfg.setPolicy("bob", old); err != nil {
		t.Fatal(err)
	}
	app := &meshApp{n: receiver, handler: receiver.routes()}
	syncPeer := func() Library {
		t.Helper()
		r := adminRequest(t, app, "/peer-sync?peer=alice&board=1", url.Values{})
		if r.Header.Get("HX-Trigger") != "catalogChanged" || receiver.status["alice"] != "" {
			t.Fatal("board sync", r.Status, receiver.status)
		}
		return receiver.peers["alice"]
	}
	before := syncPeer()
	if before.Offers["movie/11"] {
		t.Fatal("unindexed file")
	}
	save := func(ids ...string) {
		t.Helper()
		sender.mu.Lock()
		defer sender.mu.Unlock()
		if err := sender.saveFriendPolicy("bob", url.Values{"fileLibrary": ids, "policyKey": {sender.policyKey("bob")}}); err != nil {
			t.Fatal(err)
		}
	}
	save("7")
	select {
	case <-c.started:
	case <-time.After(2 * time.Second):
		t.Fatal("same grant did not repair missing index")
	}
	during := syncPeer()
	board := string(adminRequest(t, app, "/?peer=alice", nil).Body)
	close(c.release)
	waitForCatalog(t, sender)
	if !during.Updating || during.etag == before.etag || !strings.Contains(board, "好友正在更新索引") || strings.Contains(board, "好友未授权文件") {
		t.Fatal("incorrect pending state")
	}
	after := syncPeer()
	if after.Updating || !after.Offers["movie/11"] || after.etag == during.etag {
		t.Fatal("offer not refreshed")
	}
	board = string(adminRequest(t, app, "/?peer=alice", nil).Body)
	if !strings.Contains(board, "加入任务") || strings.Contains(board, "/preview") || !strings.Contains(board, "同步好友授权") {
		t.Fatal("missing preview")
	}
	preview, err := receiver.plan(t.Context(), "movie/11", "alice")
	if err != nil || len(preview.Files) != 1 || preview.Files[0].Name != "星港来信.2025.1080p.mkv" {
		t.Fatal("preview", preview, err)
	}
	save()
	if _, err = receiver.plan(t.Context(), "movie/11", "alice"); err == nil {
		t.Fatal("stale offer survived revocation")
	}
	if syncPeer().Offers["movie/11"] {
		t.Fatal("cached grant survived sync")
	}
}

func TestImplicitSTRMRespectsExplicitMappingAndRoots(t *testing.T) {
	dir := t.TempDir()
	f := mediaFile{"7", filepath.Join(dir, "local.strm")}
	access := fileAccess{Profile{LibraryIDs: []string{"7"}, Roots: []string{"/allowed"}}, []string{"7"}}
	for _, target := range []string{"/outside/A.mkv", "/outside/allowed/A.mkv", "/allowed/../outside/A.mkv", "/allowed2/A.mkv"} {
		if err := os.WriteFile(f.Path, []byte(target), 0600); err != nil {
			t.Fatal(err)
		}
		if _, name := access.resolve(f); name != "" {
			t.Fatal("accepted out-of-scope STRM", target)
		}
	}
	if err := os.WriteFile(f.Path, []byte("/allowed/A.mkv"), 0600); err != nil {
		t.Fatal(err)
	}
	access.profile.Rules = []Mapping{{dir, "/allowed/other"}}
	if _, name := access.resolve(f); name != "" {
		t.Fatal("overrode explicit mapping")
	}
	if access.candidate(mediaFile{"private", f.Path}.location()) {
		t.Fatal("ungranted library")
	}
}

func TestIncompleteEpisodeIndexKeepsOnlyMovies(t *testing.T) {
	a, _, _ := sharingApp(t)
	n := a.n
	stage := &fileStage{db: n.catalog.db}
	defer stage.close()
	browse := func(_ context.Context, kind string, _ scanReport, visit func(catalogItem)) error {
		switch kind {
		case "Movie":
			visit(catalogItem{ID: "1", LibraryID: "films", TMDB: "11", Name: "movie", Path: "/115/media/A.mkv", IndexFiles: true})
		case "Series":
			visit(catalogItem{ID: "2", LibraryID: "films", TMDB: "33", Name: "show"})
		case "Episode":
			for i := range 220 {
				visit(catalogItem{SeriesID: "2", LibraryID: "films", Path: fmt.Sprintf("/115/media/show/%d.mkv", i), IndexFiles: true})
			}
			return errNativeRead
		}
		return nil
	}
	l, err := scanNova(t.Context(), stage, browse, browse, false, nil, nil)
	if err != nil || l.episodeError == "" {
		t.Fatal("expected incomplete episode index", err)
	}
	if err = n.persistOwn(l); err != nil {
		t.Fatal(err)
	}
	got, err := n.catalog.read(localSource)
	if err != nil || len(got.fileDirs["movie/11"]) != 1 || len(got.fileDirs["tv/33"]) != 0 {
		t.Fatal("partial episode paths became visible", err)
	}
}
