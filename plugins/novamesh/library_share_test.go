package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/Mzxya/novaemby-plugins/sdk"
	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

// Two libraries have different versions of the same movie, even in the same
// directory. A CD2 key restricted to this folder sees it as its root.
type sharingCatalog struct {
	*testCatalog
	added bool
}

func (s *sharingCatalog) ListMediaCatalog(ctx context.Context, r sdk.CatalogListRequest) (*sdk.CatalogListResponse, error) {
	kind := r.Types[0]
	var items []sdk.CatalogItem
	add := func(lib, id, tmdb, name string) {
		if !slices.Contains(r.LibraryIDs, lib) {
			return
		}
		items = append(items, sdk.CatalogItem{LibraryID: lib, ID: id, Name: "Example " + tmdb, ProviderIDs: map[string]string{"Tmdb": tmdb}, Path: "/115/media/" + name, Type: kind})
	}
	switch kind {
	case "Movie":
		add("films", "1", "11", "one.mkv")
		if r.IncludeMediaInfo && len(items) > 0 {
			items[0].MediaSources = []sdk.MediaSourceSummary{{Path: "/115/media/one.mkv"}, {Path: "/115/media/one.4K.mp4"}}
		}
		add("private", "2", "11", "private.mp4")
		add("private", "3", "22", "other.mp4")
		if s.added {
			add("films", "6", "66", "new.mp4")
		}
	case "Series":
		add("films", "4", "33", "show")
	case "Episode":
		if !slices.Equal(r.LibraryIDs, []string{"films"}) {
			return nil, errors.New("episode query went outside the grant")
		}
		add("films", "5", "", "show/S01E01.mkv")
	}
	return &sdk.CatalogListResponse{Items: items}, ctx.Err()
}
func (s *sharingCatalog) Item(ctx context.Context, id string) (*sdk.Item, error) {
	return &sdk.Item{LibraryID: "films", ID: id, Type: "Episode", SeriesID: "4", Path: "/115/media/show/S01E01.mkv", SeasonNumber: new(1), EpisodeNumber: new(1)}, ctx.Err()
}
func sharingApp(t *testing.T) (*meshApp, *sharingCatalog, *fixtureDrive) {
	t.Helper()
	a := meshTest(t)
	n := a.n
	rpc := &sharingCatalog{testCatalog: &testCatalog{}}
	n.hostCatalog = sdkCatalog{rpc}
	if err := n.finishSetup("home", "https://origin.invalid"); err != nil {
		t.Fatal(err)
	}
	p := n.cfg.prefs
	p.LibraryIDs = []string{"films", "private"}
	p.ServerID = "server"
	p.Roots = []string{"/"}
	p.Rules = []Mapping{{"/115/media", "/"}}
	p.Dirs = map[string]string{"inbox": "/"}
	if err := n.cfg.saveProfile(p); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"bob", "carol"} {
		n.cfg.Peers[name] = &Peer{grant: key()}
	}
	d := &fixtureDrive{tree: map[string][]*pb.Entry{}}
	for _, name := range []string{"one.mkv", "one.4K.mp4", "private.mp4", "other.mp4", "new.mp4", "unrelated.mp4"} {
		d.tree["/"] = append(d.tree["/"], fixtureEntry(Video{name, 23, file.SHA1}))
	}
	d.tree["/show"] = []*pb.Entry{fixtureEntry(Video{"S01E01.mkv", 123, file.SHA1}), fixtureEntry(Video{"unlisted.mp4", 42, file.SHA1})}
	n.source = d
	n.refresh()
	return a, rpc, d
}
func adminRequest(t *testing.T, a *meshApp, route string, form url.Values) *sdk.Response {
	t.Helper()
	u, err := url.Parse(route)
	if err != nil {
		t.Fatal(err)
	}
	req := &sdk.Request{User: &sdk.User{IsAdmin: true}, Method: "GET", Header: http.Header{}, Context: t.Context(), Path: meshPath + u.Path, Query: u.Query()}
	if form != nil {
		req.Method = "POST"
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Body = []byte(form.Encode())
	}
	return a.serve(nil, req)
}
func TestLibraryFileSharing(t *testing.T) {
	a, rpc, d := sharingApp(t)
	n := a.n
	get := func(name, route string, expect int) *sdk.Response {
		t.Helper()
		n.mu.RLock()
		p := n.cfg.Peers[name]
		n.mu.RUnlock()
		h := http.Header{}
		h.Set("X-NovaMesh-Token", p.grant)
		u, _ := url.Parse(route)
		resp := a.serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + u.Path, Query: u.Query(), Header: h})
		if resp.Status != expect {
			t.Fatalf("%s %s: got %d, want %d", name, route, resp.Status, expect)
		}
		if bytes.Contains(resp.Body, []byte("/115")) || bytes.Contains(resp.Body, []byte("private")) || bytes.Contains(resp.Body, []byte("films")) || bytes.Contains(resp.Body, []byte("LibraryID")) {
			t.Fatal("local data leaked")
		}
		return resp
	}
	form := func(ids ...string) url.Values {
		return url.Values{"peer": {"bob"}, "policyKey": {n.policyKey("bob")}, "fileLibrary": ids}
	}
	save := func(f url.Values, want bool) {
		t.Helper()
		resp := adminRequest(t, a, "/share/policy", f)
		if (resp.Header.Get("HX-Refresh") == "true") != want {
			t.Fatalf("policy %d %s", resp.Status, resp.Body)
		}
	}
	const movie = "/v1/manifest?id=movie/11"
	const tv = "/v1/manifest?id=tv/33"
	const cat = "/v1/catalog"
	page := string(adminRequest(t, a, "/friends", nil).Body)
	if !strings.Contains(page, `name="fileLibrary" value="films"`) || !strings.Contains(page, n.policyKey("bob")) {
		t.Fatal("missing library controls")
	}
	initial := get("bob", cat, 200)
	get("bob", movie, 404)
	save(form("unselected"), false)
	grant := form("films", "films")
	save(grant, true)
	waitForCatalog(t, n)
	if !slices.Equal(n.cfg.policy("bob").FileLibraries, []string{"films"}) {
		t.Fatal("not saved")
	}
	saved := n.cfg
	if err := saved.loadProfile(); err != nil || !slices.Equal(saved.activeFileLibraries(saved.policy("bob")), []string{"films"}) {
		t.Fatal("lost persisted grant", err)
	}
	snapshot, err := n.catalog.read(localSource)
	if err != nil || len(snapshot.fileDirs["movie/11"]) != 1 || len(snapshot.fileDirs["movie/22"]) != 0 || len(snapshot.fileDirs["tv/33"]) != 1 || len(snapshot.Episodes) != 0 {
		t.Fatal("file index", err, snapshot.fileDirs)
	}
	paths, err := n.catalog.titleFiles(t.Context(), snapshot.Updated, "movie/11", n.cfg.access(n.cfg.policy("bob")))
	if err != nil || len(paths) != 2 {
		t.Fatal("lost movie variants", paths, err)
	}
	next := get("bob", cat, 200)
	var lib Library
	if json.Unmarshal(next.Body, &lib) != nil || !lib.Offers["movie/11"] || !lib.Offers["tv/33"] || len(lib.Offers) != 2 || len(lib.Episodes) != 0 || lib.Posters || initial.Header.Get("ETag") == next.Header.Get("ETag") {
		t.Fatal("bad offers", string(next.Body))
	}
	var files []Video
	if json.Unmarshal(get("bob", movie, 200).Body, &files) != nil || len(files) != 2 || files[0].Name != "one.4K.mp4" || files[1].Name != "one.mkv" {
		t.Fatal(files)
	}
	if json.Unmarshal(get("bob", tv, 200).Body, &files) != nil || len(files) != 1 || files[0].Name != "S01E01.mkv" {
		t.Fatal(files)
	}
	get("bob", "/v1/manifest?id=movie/22", 404)
	get("carol", movie, 404)
	if !bytes.Contains(get("carol", cat, 200).Body, []byte(`"Offers":{}`)) {
		t.Fatal("wrong friend's offers")
	}
	rpc.added = true
	n.refresh()
	get("bob", "/v1/manifest?id=movie/66", 200)
	// A replacement key can point to an entirely different root.
	n.cfg.CD2Read.token = key()
	get("bob", movie, 404)
	n.cfg.CD2Read.token = ""
	// An edit to the mapping suspends the grant, including cached offers.
	old := n.cfg.prefs
	altered := old
	altered.Rules = nil
	if err := n.cfg.saveProfile(altered); err != nil {
		t.Fatal(err)
	}
	get("bob", movie, 404)
	if err := n.cfg.saveProfile(old); err != nil {
		t.Fatal(err)
	}
	// Ensure in-flight CD2 reads cannot return after revocation.
	n.source = lookupFunc(func(ctx context.Context, dir string) ([]*pb.Entry, error) {
		save(form(), true)
		return d.List(ctx, dir)
	})
	get("bob", movie, 404)
	get("bob", tv, 404)
	if !bytes.Contains(get("bob", cat, 200).Body, []byte(`"Offers":{}`)) {
		t.Fatal("stale grant")
	}
	save(grant, false)
	grant = form("films")
	if err := n.selectLibraries(url.Values{"stop": {"1"}, "selection": {n.cfg.selectionKey()}}); err != nil {
		t.Fatal(err)
	}
	get("bob", cat, 503)
	if err := n.selectLibraries(url.Values{"library": {"films", "private"}, "selection": {n.cfg.selectionKey()}}); err != nil {
		t.Fatal(err)
	}
	waitForCatalog(t, n)
	grant.Set("episodes", "on")
	grant.Set("posters", "on")
	save(grant, false)
	if p := n.cfg.policy("bob"); len(p.FileLibraries) > 0 || p.Episodes || p.Posters {
		t.Fatal("grant restored from stale tab")
	}
}

func TestCD2RestrictedRoot(t *testing.T) {
	a, _, d := sharingApp(t)
	n := a.n
	f := url.Values{"section": {"storage"}, "label": {"inbox"}, "dir": {"/"}, "root": {"/"}, "from": {"/115/media"}, "to": {"/"}}
	if r := adminRequest(t, a, "/settings/profile", f); !bytes.Contains(r.Body, []byte("路径设置已保存")) {
		t.Fatal(string(r.Body))
	}
	p := n.cfg.prefs
	if !under(p.Roots, "/") || !under(p.Roots, "/one") || under([]string{"/one"}, "/") || under(p.Roots, "/one/../two") || under(p.Roots, "//bad") || under(p.Roots, "") || mapDir(p, "/115/media") != "/" || mapDir(p, "/115/media/show") != "/show" || driveDir("/one.mkv", p.Roots) != "/" {
		t.Fatal("root handling")
	}
	if got := suggestedDirs(p, []string{"/115/media", "/115/media/show"}); !slices.Equal(got, []string{"/show"}) {
		t.Fatal(got)
	}
	if r := adminRequest(t, a, "/directories?role=read&dir=%2F", nil); r.Status != 200 || strings.TrimSpace(string(r.Body)) != "[]" {
		t.Fatal("empty folder", r.Status, string(r.Body))
	}
	if _, err := receive(t.Context(), d, "/", []Video{file}); err != nil || d.calls != 1 {
		t.Fatal("receive at root", err)
	}
	if _, err := receive(t.Context(), d, "/", []Video{file}); err == nil || d.calls != 1 {
		t.Fatal("overwrote a root file")
	}
	if _, err := receive(t.Context(), d, "", []Video{file}); err == nil {
		t.Fatal("blank target")
	}
	if _, err := receive(t.Context(), d, "/a/../b", []Video{file}); err == nil {
		t.Fatal("unsafe target")
	}
}
func TestLibrarySTRMRestrictedRootWithoutMediaMount(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "电影")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	strm := filepath.Join(dir, "A.strm")
	if err := os.WriteFile(strm, []byte("/115/media/电影/A.mkv"), 0600); err != nil {
		t.Fatal(err)
	}
	video := Video{"A.mkv", 12, file.SHA1}
	drive := &fixtureDrive{tree: map[string][]*pb.Entry{"/电影": {fixtureEntry(video)}}}
	files := []mediaFile{{"films", strm}}
	profile := Profile{LibraryIDs: []string{"films"}, Roots: []string{"/"}, Rules: []Mapping{{root, "/"}}}
	access := fileAccess{profile, []string{"films"}}
	if got, err := access.manifest(t.Context(), drive, files); err != nil || !slices.Equal(got, []Video{video}) {
		t.Fatalf("STRM under a restricted CD2 root: %v, %v", got, err)
	}
	if err := os.WriteFile(strm, []byte("/115/media/其他/A.mkv"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := access.manifest(t.Context(), drive, files); err == nil || len(got) != 0 {
		t.Fatal("matched a file with the same name in a different directory")
	}
}

func TestLibrarySTRMExactFile(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "local.strm")
	f := []mediaFile{{"7", filePath}}
	p := Profile{LibraryIDs: []string{"7"}, Roots: []string{"/"}, Rules: []Mapping{{dir, "/"}}}
	access := fileAccess{p, []string{"7"}}
	d := &fixtureDrive{tree: map[string][]*pb.Entry{"/": {fixtureEntry(file), fixtureEntry(Video{"other.mp4", 12, file.SHA1})}}}
	for _, input := range []string{"/test.mp4", "https://auth:pw@host.invalid/test.mp4?token=hidden", "https://host.invalid/d/115/media/test.mp4"} {
		if err := os.WriteFile(filePath, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		v, err := access.manifest(t.Context(), d, f)
		if err != nil || len(v) != 1 || v[0] != file {
			t.Fatal("root file", v, err)
		}
	}
	if err := os.WriteFile(filePath, []byte("unknown"), 0600); err != nil {
		t.Fatal(err)
	}
	if v, err := access.manifest(t.Context(), d, f); err == nil || len(v) > 0 {
		t.Fatal("guessed a file")
	}
}

// Both friends have the same TMDB title but each receives only the version
// in their grant. The drive alone receives the read credential.
func TestLibraryCredentialBoundary(t *testing.T) {
	a, _, _ := sharingApp(t)
	n := a.n
	read, write := key(), key()
	route := service + "GetSubFiles"
	server := httptest.NewServer(connect.NewServerStreamHandler(route, func(_ context.Context, r *connect.Request[pb.ListDir], s *connect.ServerStream[pb.Items]) error {
		if r.Header().Get("Authorization") != "Bearer "+read || r.Header().Get("X-NovaMesh-Token") != "" || r.Msg.Path != "/" {
			t.Error("unexpected drive request")
		}
		return s.Send(&pb.Items{Entries: []*pb.Entry{fixtureEntry(Video{"a.mkv", 12, file.SHA1}), fixtureEntry(Video{"b.mp4", 34, file.SHA1})}})
	}))
	defer server.Close()
	if err := a.applyDriveConfig(sdk.Config{"cd2URL": server.URL, "cd2ReadKey": read, "cd2WriteKey": write}, false); err != nil {
		t.Fatal(err)
	}
	for _, f := range []mediaFile{{"films", "/115/media/a.mkv"}, {"private", "/115/media/b.mp4"}} {
		n.own.rememberDir("movie/11", f.LibraryID, f.Path)
		if _, err := n.catalog.db.Exec("INSERT INTO local_file_paths VALUES(?,?,?,?)", localSource, "movie/11", f.LibraryID, f.Path); err != nil {
			t.Fatal(err)
		}
	}
	for name, id := range map[string]string{"bob": "films", "carol": "private"} {
		if err := n.cfg.setPolicy(name, Policy{FileLibraries: []string{id}, FileScope: n.cfg.fileScope()}); err != nil {
			t.Fatal(err)
		}
	}
	for name, want := range map[string]string{"bob": "a.mkv", "carol": "b.mp4"} {
		h := http.Header{}
		h.Set("X-NovaMesh-Token", n.cfg.Peers[name].grant)
		for _, p := range []string{"/v1/catalog", "/v1/manifest"} {
			resp := a.serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + p, Header: h, Query: url.Values{"id": {"movie/11"}}})
			wire, _ := json.Marshal(resp.Header)
			for _, secret := range []string{read, write, server.URL, "/115/media", n.cfg.Peers[name].grant} {
				if resp.Status != 200 || bytes.Contains(wire, []byte(secret)) || bytes.Contains(resp.Body, []byte(secret)) {
					t.Fatal("peer response failed credential isolation")
				}
			}
			if p == "/v1/manifest" {
				var out []Video
				if json.Unmarshal(resp.Body, &out) != nil || len(out) != 1 || out[0].Name != want {
					t.Fatal("cross-library disclosure", name)
				}
			}
		}
	}
}
