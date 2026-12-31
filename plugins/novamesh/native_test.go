package main

import (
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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/Mzxya/novaemby-plugins/sdk"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type testCatalog struct {
	calls, details int
	movie          string
	streamDir      string
	bad            string
	match          string
	query          sdk.ExternalMatchQuery
}

func (h *testCatalog) ListMediaCatalog(ctx context.Context, req sdk.CatalogListRequest) (*sdk.CatalogListResponse, error) {
	h.calls++
	if len(req.LibraryIDs) != 1 || req.Limit != 200 || len(req.Types) != 1 || req.IncludeMediaInfo {
		return nil, invalid
	}
	kind := req.Types[0]
	item := sdk.CatalogItem{LibraryID: req.LibraryIDs[0], ID: "11", Type: kind, Name: "测试片名", Year: 2023, Path: "/private/series", ProviderIDs: map[string]string{"Tmdb": "42"}}
	out := &sdk.CatalogListResponse{}
	if kind == "Movie" {
		item.ID = "9"
		item.Path = "/private/movie/demo.strm"
		if req.Cursor == 0 {
			out.HasMore = true
			out.NextCursor = 9
			if h.bad == "cursor" {
				out.NextCursor = 0
			}
		} else if req.Cursor == 9 {
			if h.bad != "overlap" {
				item.ID = "10"
			}
			item.ProviderIDs["Tmdb"] = "43"
			if h.movie != "" {
				item.ProviderIDs["Tmdb"] = h.movie
			}
		} else {
			return nil, invalid
		}
	}
	if kind == "Episode" {
		item.ID = "12"
	}
	if h.streamDir != "" && kind == "Movie" {
		item.Path = filepath.Join(h.streamDir, "movie.strm")
	}
	if h.bad == "scope" {
		item.LibraryID = "unknown"
	}
	out.Items = []sdk.CatalogItem{item}
	return out, ctx.Err()
}
func (h *testCatalog) Item(_ context.Context, id string) (*sdk.Item, error) {
	h.details++
	if h.bad == "episode" {
		return nil, errors.New("sensitive server error")
	}
	i := &sdk.Item{ID: id, LibraryID: "7", SeriesID: "11", Type: "Episode", SeasonNumber: new(1), EpisodeNumber: new(3), Path: "/private/season/S01E03.mkv"}
	if h.bad == "detailScope" {
		i.LibraryID = "8"
	}
	return i, nil
}
func (h *testCatalog) MatchExternalItems(_ context.Context, q []sdk.ExternalMatchQuery) (*sdk.ExternalMatchResponse, error) {
	h.query = q[0]
	return &sdk.ExternalMatchResponse{Results: []sdk.ExternalMatchResult{{Key: q[0].Key, Status: h.match}}}, nil
}

func TestNativeCatalog(t *testing.T) {
	a := meshTest(t)
	n := a.n
	rpc := &testCatalog{}
	n.hostCatalog = sdkCatalog{rpc}
	n.refresh()
	if rpc.calls != 0 {
		t.Fatal("unconfigured request")
	}
	n.cfg.prefs.ServerID = "server"
	n.cfg.prefs.LibraryIDs = []string{"7"}
	n.refresh()
	if len(n.own.Titles) != 3 || rpc.details != 0 || rpc.calls != 3 || !slices.Equal(n.own.paths["movie/42"], []string{"/private/movie"}) {
		t.Fatal("titles", n.status, rpc)
	}
	n.cfg.prefs.IndexEpisodes = true
	n.refresh()
	if !slices.Equal(n.own.Episodes["tv/42"], []int{1003}) || rpc.details != 1 {
		t.Fatal("details", n.status)
	}
	raw, _ := json.Marshal(n.own)
	if strings.Contains(string(raw), "private") || strings.Contains(string(raw), "LibraryID") {
		t.Fatal("local fields exported")
	}
	before := n.own.Updated
	for _, bad := range []string{"episode", "episode", "scope", "cursor", "overlap", "detailScope"} {
		rpc.bad = bad
		n.refresh()
		got, err := n.catalog.read(localSource)
		if err != nil || !got.Updated.Equal(before) || !n.own.Updated.Equal(before) || len(got.Episodes["tv/42"]) != 1 || n.status[n.cfg.Name] == "" || strings.Contains(n.status[n.cfg.Name], "sensitive") {
			t.Fatalf("%s: %v %v", bad, n.status, err)
		}
	}
}

func waitForCatalog(t *testing.T, n *node) {
	t.Helper()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		n.mu.RLock()
		ready := len(n.own.Titles) > 0 && n.refreshCancel == nil
		n.mu.RUnlock()
		if ready {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("catalog refresh timeout")
}

func TestNativeLibrarySettings(t *testing.T) {
	a := meshTest(t)
	if err := a.n.finishSetup("home", "https://nova.example.org"); err != nil {
		t.Fatal(err)
	}
	n := a.n
	n.cfg.Peers["friend"] = &Peer{grant: key()}
	n.cfg.prefs.Policies = map[string]Policy{policyID("friend", n.cfg.Peers["friend"]): {Episodes: true, Shares: map[string]Share{"movie/42": {}}}}
	post := func(form url.Values) *sdk.Response {
		h := http.Header{}
		h.Set("Content-Type", "application/x-www-form-urlencoded")
		h.Set("Sec-Fetch-Site", "same-origin")
		return a.serve(nil, &sdk.Request{Context: t.Context(), Path: meshPath + "/settings/libraries", Method: "POST", User: &sdk.User{IsAdmin: true}, Header: h, Body: []byte(form.Encode())})
	}
	initial := n.cfg.selectionKey()
	for _, id := range []string{"", "*", "0", "1/2"} {
		if res := post(url.Values{"library": {id}, "selection": {initial}}); !strings.Contains(string(res.Body), "请核对媒体库 ID") {
			t.Fatal("invalid selection", id)
		}
	}
	form := url.Values{"library": {"7", "7"}, "selection": {initial}}
	if res := post(form); !strings.Contains(string(res.Body), "已保存 1 个媒体库") || !strings.Contains(string(res.Body), `hx-swap-oob="true"`) || !strings.Contains(string(res.Body), n.cfg.selectionKey()) {
		t.Fatal(string(res.Body))
	}
	waitForCatalog(t, n)
	if !n.cfg.catalogReady() || len(n.cfg.prefs.LibraryIDs) != 1 || n.cfg.policy("friend").Episodes || len(n.cfg.policy("friend").Shares) > 0 {
		t.Fatal("invalid settings")
	}
	if !strings.Contains(string(post(form).Body), "共享范围已变化") {
		t.Fatal("stale selection")
	}
	path := n.cfg.profilePath()
	var c = Config{Name: n.cfg.Name, dataDir: n.cfg.dataDir, hostID: "server"}
	if c.loadProfile() != nil || !c.catalogReady() {
		t.Fatal("selection not persisted", path)
	}
	if !strings.Contains(string(post(url.Values{"stop": {"1"}, "selection": {c.selectionKey()}}).Body), "已停止共享片单") {
		t.Fatal("stop")
	}
	if n.cfg.catalogReady() || len(n.own.Titles) != 0 {
		t.Fatal("selection still active")
	}
	if _, err := n.catalog.read(localSource); err == nil {
		t.Fatal("old snapshot retained")
	}
}

func TestNativeMatch(t *testing.T) {
	rpc := &testCatalog{}
	c := sdkCatalog{rpc}
	for _, tc := range []struct {
		status, id  string
		present, ok bool
	}{
		{"unmatched", "movie/43", false, true}, {"matched", "movie/43", false, false}, {"matched", "tv/43", true, true},
		{"unmatched", "tv/43", true, false}, {"ambiguous", "tv/43", true, false}, {"conflict", "movie/43", false, false},
	} {
		rpc.match = tc.status
		err := c.checkTitle(t.Context(), []string{"7"}, tc.id, tc.present)
		if (err == nil) != tc.ok || rpc.query.TMDB != "43" || !slices.Equal(rpc.query.LibraryIDs, []string{"7"}) {
			t.Fatal(tc, err)
		}
	}
}

func TestHostConfiguration(t *testing.T) {
	a := meshTest(t)
	p := a.plugin()
	if p.Tasks["CatalogSync"] == nil || p.OnConfigure == nil {
		t.Fatal("missing SDK callbacks")
	}
	n := a.n
	r, w := key(), key()
	if err := n.finishSetup("home", "https://nova.example.org"); err != nil {
		t.Fatal(err)
	}
	var reads, writes atomic.Int32
	var offline atomic.Bool
	path := service + "GetSubFiles"
	mux := http.NewServeMux()
	mux.Handle(path, connect.NewServerStreamHandler(path, func(_ context.Context, req *connect.Request[pb.ListDir], stream *connect.ServerStream[pb.Items]) error {
		if req.Msg.Path != "/" {
			t.Error("save probed a subdirectory")
		}
		switch req.Header().Get("Authorization") {
		case "Bearer " + r:
			reads.Add(1)
		case "Bearer " + w:
			writes.Add(1)
		default:
			return connect.NewError(connect.CodeUnauthenticated, errors.New("private error"))
		}
		if offline.Load() {
			return connect.NewError(connect.CodeUnavailable, errors.New("private error"))
		}
		return stream.Send(&pb.Items{Entries: []*pb.Entry{{Directory: true, Name: "private"}}})
	}))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Error("unexpected CD2 RPC")
		http.NotFound(w, r)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	addr := server.URL
	cfg := sdk.Config{"cd2URL": addr, "cd2ReadKey": r, "cd2WriteKey": w}
	if err := a.applyDriveConfig(cfg, false); err != nil || reads.Load() != 0 || writes.Load() != 0 {
		t.Fatal("boot should not probe drives", err)
	}
	if err := p.OnConfigure(nil, cfg); err != nil || reads.Load() != 1 || writes.Load() != 1 {
		t.Fatal("saving even unchanged keys must validate both", err)
	}
	if n.receiver == nil || n.source == nil {
		t.Fatal("missing CD2 roles")
	}
	old := n.receiverVersion
	for _, tc := range []struct{ read, write, role string }{{key(), w, "分享密钥"}, {r, key(), "接收密钥"}} {
		err := p.OnConfigure(nil, sdk.Config{"cd2URL": addr, "cd2ReadKey": tc.read, "cd2WriteKey": tc.write})
		if err == nil || !strings.Contains(err.Error(), tc.role) || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), tc.read) || strings.Contains(err.Error(), tc.write) || n.cfg.CD2Read.token != r || n.cfg.CD2Write.token != w || n.receiverVersion != old {
			t.Fatal("failed probe changed configuration or exposed upstream data")
		}
	}
	offline.Store(true)
	if err := p.OnConfigure(nil, cfg); err == nil || n.receiverVersion != old {
		t.Fatal("accepted offline CD2 settings")
	}
	offline.Store(false)
	for _, bad := range []sdk.Config{
		{"cd2URL": addr, "cd2ReadKey": r, "cd2WriteKey": r},
		{"cd2URL": "https://other.invalid", "cd2ReadKey": r},
		{"cd2URL": addr, "cd2ReadKey": "********"},
		{"cd2URL": "http://public.invalid", "cd2WriteKey": key()},
	} {
		if p.OnConfigure(nil, bad) == nil || n.receiverVersion != old || n.cfg.CD2Write.token != w {
			t.Fatal("invalid settings took effect")
		}
	}
	res := a.serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + "/settings", User: &sdk.User{IsAdmin: true}})
	page := string(res.Body)
	if strings.Contains(page, r) || strings.Contains(page, w) || strings.Contains(page, "/test/read") || strings.Contains(page, "/test/write") || !strings.Contains(page, "settings-tabs") || strings.Contains(page, "/settings/save") {
		t.Fatal("host settings exposed or unavailable")
	}
	if _, err := os.Stat(filepath.Join(n.cfg.dataDir, n.cfg.Name+".connections.json")); !os.IsNotExist(err) {
		t.Fatal("plugin persisted credentials")
	}
	if err := p.OnConfigure(nil, sdk.Config{"cd2URL": addr, "cd2ReadKey": r}); err != nil || n.source == nil || n.receiver != nil {
		t.Fatal("read-only", err)
	}
	if err := p.OnConfigure(nil, sdk.Config{"cd2URL": addr, "cd2WriteKey": w}); err != nil || n.source != nil || n.receiver == nil {
		t.Fatal("receive only", err)
	}
	offline.Store(true)
	if err := p.OnConfigure(nil, sdk.Config{}); err != nil || n.receiver != nil || n.source != nil {
		t.Fatal("clear secrets", err)
	}
}

func TestNativeRebootAndCanceledScan(t *testing.T) {
	dir := t.TempDir()
	boot := func(server string) *meshApp {
		a := new(meshApp)
		if err := a.openHost(dir, server, sdkCatalog{&testCatalog{}}); err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := boot("first")
	n := a.n
	if err := n.selectLibraries(url.Values{"selection": {n.cfg.selectionKey()}, "library": {"7"}}); err != nil {
		t.Fatal(err)
	}
	waitForCatalog(t, n)
	stamp := n.own.Updated
	ctx, cancel := context.WithCancel(t.Context())
	run := n.prepareRefresh(ctx, nil)
	cancel()
	if !errors.Is(run(), context.Canceled) || n.refreshCancel != nil || n.own.Updated != stamp {
		t.Fatal("canceled scan replaced valid catalog")
	}
	a.changed(nil, sdk.Event{Name: "metadata.item_ready", Data: json.RawMessage(`{"LibraryID":8}`)})
	a.changed(nil, sdk.Event{Name: "library.versions_changed", Data: json.RawMessage(`{"LibraryID":"7"}`)})
	if n.cfg.prefs.Minutes != 0 || len(a.dirty) != 0 {
		t.Fatal("a fresh installation must ignore events in manual mode")
	}
	if _, err := a.syncTask(nil, nil); err == nil || !strings.Contains(err.Error(), "手动") {
		t.Fatal("manual mode must skip scheduled scans")
	}
	v := n.cfg.prefs
	v.Minutes = 60
	if err := n.cfg.saveProfile(v); err != nil {
		t.Fatal(err)
	}
	a.changed(nil, sdk.Event{Name: "metadata.item_ready", Data: json.RawMessage(`{"LibraryID":8}`)})
	if len(a.dirty) != 0 {
		t.Fatal("unselected library triggered scan")
	}
	a.changed(nil, sdk.Event{Name: "library.versions_changed", Data: json.RawMessage(`{"LibraryID":"7"}`)})
	if len(a.dirty) != 1 {
		t.Fatal("selected library did not trigger scan")
	}
	a.shutdown(nil)
	a = boot("first")
	if !a.n.cfg.catalogReady() || a.n.cfg.prefs.Minutes != 60 || !a.n.own.Updated.Equal(stamp) || len(a.n.own.Titles) != 3 {
		t.Fatal("restore")
	}
	a.shutdown(nil)
	a = boot("other")
	defer a.shutdown(nil)
	if a.n.cfg.catalogReady() || len(a.n.own.Titles) > 0 {
		t.Fatal("restored another host's selection")
	}
}

func (n *node) refresh() {
	if run := n.prepareRefresh(context.Background(), nil); run != nil {
		run()
	}
}

type waitingCatalog struct {
	*testCatalog
	started, stopped chan struct{}
}

func (c *waitingCatalog) ListMediaCatalog(ctx context.Context, _ sdk.CatalogListRequest) (*sdk.CatalogListResponse, error) {
	close(c.started)
	<-ctx.Done()
	close(c.stopped)
	return nil, ctx.Err()
}

func TestShutdownDrainsBackgroundScan(t *testing.T) {
	a := new(meshApp)
	c := &waitingCatalog{&testCatalog{}, make(chan struct{}), make(chan struct{})}
	if err := a.openHost(t.TempDir(), "server", sdkCatalog{c}); err != nil {
		t.Fatal(err)
	}
	n := a.n
	if err := n.selectLibraries(url.Values{"selection": {n.cfg.selectionKey()}, "library": {"7"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.started:
	case <-time.After(2 * time.Second):
		t.Fatal("scan never started")
	}
	n.startRefresh()
	if n.prepareRefresh(t.Context(), nil) != nil {
		t.Fatal("overlapping scans")
	}
	a.shutdown(nil)
	select {
	case <-c.stopped:
	default:
		t.Fatal("closed the DB before stopping the scan")
	}
	if n.refreshCancel != nil || n.prepareRefresh(t.Context(), nil) != nil {
		t.Fatal("scan survived shutdown")
	}
}

func TestUnchangedScanReusesIndex(t *testing.T) {
	n := meshTest(t).n
	n.cfg.prefs.ServerID, n.cfg.prefs.LibraryIDs = "server", []string{"7"}
	n.refresh()
	first := n.own
	_, err := n.catalog.db.Exec("CREATE TRIGGER keep_titles BEFORE DELETE ON titles BEGIN SELECT RAISE(ABORT,'unexpected rewrite'); END")
	if err != nil {
		t.Fatal(err)
	}
	n.refresh()
	got, err := n.catalog.read(localSource)
	if err != nil || !got.Updated.After(first.Updated) || !got.Updated.Equal(n.own.Updated) || len(n.status) != 0 {
		t.Fatal("failed to reuse existing rows", err, n.status)
	}
	next := n.own
	next.paths = map[string][]string{"movie/42": {"/updated/path"}}
	if n.persistOwn(next) == nil {
		t.Fatal("changes to local paths must rebuild the index")
	}
}

func TestStopOnlyCurrentSync(t *testing.T) {
	a := meshTest(t)
	n := a.n
	if err := n.finishSetup("home", "https://home.example"); err != nil {
		t.Fatal(err)
	}
	v := n.cfg.prefs
	v.ServerID, v.LibraryIDs = "server", []string{"7"}
	if err := n.cfg.saveProfile(v); err != nil {
		t.Fatal(err)
	}
	n.refresh()
	previous := n.own.Updated
	c := &waitingCatalog{&testCatalog{}, make(chan struct{}), make(chan struct{})}
	n.hostCatalog = sdkCatalog{c}
	n.startRefresh()
	select {
	case <-c.started:
	case <-time.After(time.Second):
		t.Fatal("not started")
	}
	n.mu.RLock()
	id := n.progress.ID
	n.mu.RUnlock()
	call := func(method, path string, q url.Values) string {
		t.Helper()
		resp := a.serve(nil, &sdk.Request{Context: t.Context(), User: &sdk.User{IsAdmin: true}, Method: method, Path: meshPath + path, Query: q})
		if resp.Status != 200 {
			t.Fatal(resp.Status)
		}
		return string(resp.Body)
	}
	for _, q := range []url.Values{nil, {"scope": {"1"}}} {
		if !strings.Contains(call("GET", "/sync-state", q), "stop="+id) {
			t.Fatal("missing stop control")
		}
	}
	if !strings.Contains(call("POST", "/refresh", url.Values{"stop": {"old"}}), "已结束") {
		t.Fatal("accepted stale cancel")
	}
	if !strings.Contains(call("POST", "/refresh", url.Values{"stop": {id}}), "正在停止") {
		t.Fatal("failed to cancel")
	}
	waitForCatalog(t, n)
	if n.own.Updated != previous || !n.cfg.catalogReady() || n.status[n.cfg.Name] != "" || !n.progress.Stopped {
		t.Fatal("invalidated saved scope or prior catalog")
	}
	n.hostCatalog = sdkCatalog{&testCatalog{}}
	n.refresh()
	if n.progress.Stopped || !n.own.Updated.After(previous) {
		t.Fatal("could not start again")
	}
}

type interruptedEpisodes struct {
	*testCatalog
	interrupt context.CancelFunc
}

func (h interruptedEpisodes) Item(ctx context.Context, _ string) (*sdk.Item, error) {
	h.interrupt()
	return nil, ctx.Err()
}

func TestInterruptedFirstEpisodeScan(t *testing.T) {
	a := meshTest(t)
	n := a.n
	v := n.cfg.prefs
	v.ServerID, v.LibraryIDs, v.IndexEpisodes = "server", []string{"7"}, true
	if err := n.cfg.saveProfile(v); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n.hostCatalog = sdkCatalog{interruptedEpisodes{&testCatalog{}, cancel}}
	run := n.prepareRefresh(ctx, nil)
	if !errors.Is(run(), context.Canceled) {
		t.Fatal("not interrupted")
	}
	got, err := n.catalog.read(localSource)
	if err != nil || n.own.Updating || got.Updating || len(got.Titles) != 3 || got.episodeError == "" || n.status[n.cfg.Name] != "" {
		t.Fatal("left a permanent in-progress snapshot", err)
	}
}
