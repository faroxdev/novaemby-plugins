package main

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

func meshTest(t *testing.T) *meshApp {
	t.Helper()
	a := new(meshApp)
	if err := a.openHost(t.TempDir(), "server", sdkCatalog{&testCatalog{}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.shutdown(nil) })
	return a
}

func TestNavigationAndAppearance(t *testing.T) {
	a := meshTest(t)
	get := func(path string, query url.Values) string {
		t.Helper()
		r := a.serve(nil, &sdk.Request{
			Context: t.Context(), Method: "GET", Path: meshPath + path, Query: query,
			Header: http.Header{"Hx-Request": {"true"}}, User: &sdk.User{IsAdmin: true},
		})
		if r.Status != http.StatusOK {
			t.Fatalf("GET %s returned %d", path, r.Status)
		}
		return string(r.Body)
	}
	checkAppearance := func(html string) {
		t.Helper()
		if !strings.Contains(html, `class="version">v`+manifestInfo.Version+`</span>`) ||
			!strings.Contains(html, meshPath+"/assets/theme.js") || strings.Count(html, `name="appearance"`) != 3 {
			t.Fatal("missing plugin version or theme controls")
		}
	}
	checkAppearance(get("/", nil))
	get("/assets/theme.js", nil)
	if err := a.n.finishSetup("home", "https://example.invalid"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/", "/friends", "/tasks", "/settings"} {
		html := get(path, nil)
		checkAppearance(html)
		if !strings.Contains(html, `hx-target="#workspace"`) || !strings.Contains(html, `id="workspace" hx-history-elt`) {
			t.Errorf("%s did not return a navigable page", path)
		}
	}
	for _, fragment := range []string{get("/friends", url.Values{"state": {"old-waiting"}}), get("/tasks", url.Values{"partial": {"1"}})} {
		if strings.Contains(fragment, `id="workspace"`) || !strings.Contains(fragment, "<") {
			t.Error("polling must return a fragment")
		}
	}
}

func TestMeshAdminAndScope(t *testing.T) {
	a := meshTest(t)
	admin := &sdk.User{IsAdmin: true}
	call := func(method, path string, user *sdk.User) *sdk.Response {
		return a.serve(nil, &sdk.Request{Context: t.Context(), Path: meshPath + path, Method: method, User: user})
	}
	if call("GET", "/settings", nil).Status != 401 || call("GET", "/settings", &sdk.User{}).Status != 403 || call("POST", "/refresh", &sdk.User{}).Status != 403 || call("GET", "/v1/catalog", admin).Status != 401 || call("POST", "/v1/pair/request", nil).Status != 401 || call("GET", "/v1/../settings", nil).Status != 404 {
		t.Fatal("route isolation")
	}
	for _, p := range []string{"", "/", "/settings", "/friends", "/tasks"} {
		page := string(call("GET", p, admin).Body)
		if !strings.Contains(page, "id=\"setup\"") || strings.Contains(page, "library-scope") || strings.Contains(page, "/friends/create") || strings.Contains(page, a.n.cfg.Name) {
			t.Fatal("unexpected first run", p)
		}
	}
	for _, path := range []string{"/settings/libraries", "/friends/create", "/refresh", "/settings/profile"} {
		if call("POST", path, admin).Status != http.StatusConflict {
			t.Fatalf("setup did not block %s", path)
		}
	}
	submit := func(name, address string) *sdk.Response {
		body := url.Values{"alias": {name}, "public": {address}}
		return a.serve(nil, &sdk.Request{Context: t.Context(), Path: meshPath + "/settings/setup", Method: "POST", User: admin, Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, Body: []byte(body.Encode())})
	}
	for _, bad := range [][2]string{{"", "https://nova.example.org"}, {"home", ""}, {"home", "http://nova.example.org"}, {"home", "https://nova.example.org/web/"}, {"home", "https://nova.example.org:99999"}} {
		if r := submit(bad[0], bad[1]); r.Header.Get("HX-Redirect") != "" || a.n.cfg.PublicURL != "" || len(r.Body) == 0 {
			t.Fatal("accepted invalid host", bad)
		}
	}
	const addr = "https://nova.example.org:8443"
	if r := submit("home", addr+"/"); r.Header.Get("HX-Redirect") != meshPath+"/settings#nova" || a.n.cfg.PublicURL != addr+meshPath || a.n.cfg.alias() != "home" || a.n.cfg.prefs.Minutes != 0 {
		t.Fatal("setup not saved")
	}
	submit("other", "https://other.example.org")
	if a.n.cfg.PublicURL != addr+meshPath || a.n.cfg.alias() != "home" {
		t.Fatal("old setup page silently overwrote settings")
	}
	for _, p := range []string{"", "/settings", "/friends", "/tasks"} {
		res := call("GET", p, admin)
		html := string(res.Body)
		if !strings.HasPrefix(res.Header.Get("Content-Type"), "text/html") || res.Status != 200 || !strings.Contains(html, "</html>") || !strings.Contains(html, "/novamesh/assets/app.js") || !strings.Contains(html, "NovaMesh") || strings.Contains(html, "/logout") || strings.Contains(html, "/password") || strings.Contains(html, "#ZgotmplZ") {
			t.Errorf("bad page %s end %q", p, html[max(0, len(html)-135):])
		}
	}
	if call("GET", "/assets/app.js", admin).Status != 200 {
		t.Fatal("asset")
	}
	body := string(call("GET", "/settings", admin).Body)
	if !strings.Contains(body, "library-scope") || !strings.Contains(body, "library-all") || strings.Contains(body, "nova-login") || strings.Contains(body, "novaKey") || strings.Contains(body, "novaURL") {
		t.Fatal("plugin settings should use the host without another login")
	}
	if !strings.Contains(body, "settings-tabs") || strings.Contains(body, "/test/read") || strings.Contains(body, "/test/write") || strings.Contains(body, "id=\"cd2\"") || !strings.Contains(body, "value=\""+addr+"\"") {
		t.Fatal("host settings leaked duplicate controls or lost external address")
	}
	if call("POST", "/test/read", admin).Status != 404 {
		t.Fatal("obsolete CD2 test still exposed in hosted mode")
	}
	cross := a.serve(nil, &sdk.Request{Context: t.Context(), Method: "POST", Path: meshPath + "/settings/profile",
		User: admin, Header: http.Header{"Sec-Fetch-Site": {"cross-site"}}})
	if cross.Status != 403 {
		t.Fatal("cross-origin post accepted")
	}
}

func TestMeshPairingRestartAndTransfer(t *testing.T) {
	a, b := meshTest(t), meshTest(t)
	host := func(m *meshApp, name string) *httptest.Server {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" || r.Header.Get("X-NovaMesh-Token") == "" {
				t.Error("invalid token transport")
			}
			body, _ := io.ReadAll(r.Body)
			out := m.serve(nil, &sdk.Request{Context: r.Context(), Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), Header: r.Header, Body: body})
			for k, v := range out.Header {
				w.Header()[k] = v
			}
			w.WriteHeader(out.Status)
			w.Write(out.Body)
		}))
		t.Cleanup(srv.Close)
		m.n.cfg.prefs.ServerID, m.n.cfg.prefs.LibraryIDs = "server", []string{"7"}
		v := m.n.cfg.prefs
		v.Alias, v.PublicURL = name, srv.URL+meshPath
		if err := m.n.cfg.saveProfile(v); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		m.n.hostCatalog.(sdkCatalog).host.(*testCatalog).streamDir = dir
		if err := os.WriteFile(filepath.Join(dir, "movie.strm"), []byte("/cloud/movies/extra/test.mp4"), 0600); err != nil {
			t.Fatal(err)
		}
		m.n.refresh()
		return srv
	}
	s := host(a, "alice")
	rpc := &testCatalog{movie: "44", match: "unmatched"}
	b.n.hostCatalog = sdkCatalog{rpc}
	sb := host(b, "bob")
	old := client
	client = s.Client()
	defer func() { client = old }()
	post := func(m *meshApp, action string, f url.Values) string {
		if f == nil {
			f = url.Values{}
		}
		if h := m.n.pairing.active; h != nil {
			f.Set("id", h.ID)
		}
		h := http.Header{}
		h.Set("Content-Type", "application/x-www-form-urlencoded")
		h.Set("X-Nova-CSRF", "test")
		r := m.serve(nil, &sdk.Request{Context: context.Background(), Method: "POST", Path: meshPath + "/friends/" + action, User: &sdk.User{IsAdmin: true}, Header: h, Body: []byte(f.Encode())})
		if r.Status != 200 {
			t.Fatal(action, r.Status)
		}
		return string(r.Body)
	}
	post(a, "preview", url.Values{"code": {s.URL + meshPath + "#other." + key()}})
	if a.n.pairing.active != nil {
		t.Fatal("accepted self-invite")
	}
	post(a, "create", nil)
	code := a.n.cfg.PublicURL + "#alice." + a.n.pairing.active.Invite
	post(b, "preview", url.Values{"code": {" " + code + " "}})
	if a.n.cfg.PublicURL != s.URL+meshPath || b.n.cfg.PublicURL != sb.URL+meshPath {
		t.Fatal("each host should use its own HTTPS origin")
	}
	post(b, "join", nil)
	waiting := b.n.pairing.active.ID + "-waiting"
	if a.n.pairing.active.Stage != "review" {
		t.Fatal("join failed")
	}
	if !strings.Contains(post(a, "approve", nil), "配对成功") {
		t.Fatal("approval failed")
	}
	poll := b.serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + "/friends", User: &sdk.User{IsAdmin: true}, Query: url.Values{"state": {waiting}}})
	if !strings.Contains(string(poll.Body), "配对成功") || strings.Contains(string(poll.Body), "<html") {
		t.Fatal("joining host should see confirmation in the polling fragment")
	}
	restart := func(m *meshApp) {
		t.Helper()
		dir := filepath.Dir(m.n.cfg.dataDir)
		catalog, existing, origin := m.n.hostCatalog, m.n.cfg.Peers, m.n.cfg.PublicURL
		m.shutdown(nil)
		m.n = nil
		if err := m.openHost(dir, "server", catalog); err != nil {
			t.Fatal(err)
		}
		if m.n.cfg.PublicURL != origin || m.n.pairing.active != nil || len(m.n.cfg.Peers) != len(existing) {
			t.Fatal("restart lost server settings or restored a pending invitation")
		}
		for name, oldPeer := range existing {
			p := m.n.cfg.Peers[name]
			if p == nil || p.URL != oldPeer.URL || p.token != oldPeer.token || p.grant != oldPeer.grant {
				t.Fatal("saved credentials changed for", name)
			}
		}
	}
	restart(a)
	restart(b)
	c := meshTest(t)
	host(c, "carol")
	post(a, "create", url.Values{"local": {"https://another.invalid"}})
	if a.n.cfg.PublicURL != s.URL+meshPath || a.n.pairing.active == nil {
		t.Fatal("subsequent invites should reuse the saved address")
	}
	next := a.n.cfg.PublicURL + "#alice." + a.n.pairing.active.Invite
	post(c, "preview", url.Values{"code": {next}})
	post(c, "join", nil)
	if next == code || !strings.Contains(post(a, "approve", nil), "配对成功") || len(a.n.cfg.Peers) != 2 || len(c.n.cfg.Peers) != 1 {
		t.Fatal("adding a friend requires a new invite and must preserve the first pair")
	}
	restart(a)
	restart(c)
	if len(a.n.peers) != 0 || len(b.n.peers) != 0 || len(c.n.peers) != 0 {
		t.Fatal("manual mode should not pull catalogs while pairing or restarting")
	}
	for _, pair := range []struct {
		host *meshApp
		name string
	}{{a, "carol"}, {c, "alice"}} {
		n := pair.host.n
		n.fetchPeer(t.Context(), pair.name, n.cfg.Peers[pair.name])
		if len(n.peers[pair.name].Titles) == 0 {
			t.Fatal("second friendship did not survive restart")
		}
	}
	for name, m := range map[string]*meshApp{"bob": a, "alice": b} {
		m.n.fetchPeer(t.Context(), name, m.n.cfg.Peers[name])
		m.n.mu.RLock()
		pair := m.n.comparison(name)
		m.n.mu.RUnlock()
		if pair.Mine.Movies != 1 || pair.Theirs.Movies != 1 || pair.Common.TV != 0 || pair.Common.Movies != 1 {
			t.Fatal("pair comparison unavailable", name)
		}
	}

	// Both peers have a fresh scoped index. Authorize only Alice's extra
	// movie, then change the live match between preview and execution.
	const source = "/cloud/movies/extra"
	const dest = "/cloud/inbox"
	const id = "movie/43"
	a.n.mu.Lock()
	a.n.source = &fixtureDrive{tree: map[string][]*pb.Entry{source: {fixtureEntry(file)}}}
	a.n.cfg.prefs.Roots = []string{"/cloud/movies"}
	err := a.n.cfg.setPolicy("bob", Policy{Shares: map[string]Share{id: {Dirs: []string{source}, Digest: fingerprint([]Video{file})}}})
	a.n.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	drive := &fixtureDrive{tree: map[string][]*pb.Entry{}}
	b.n.mu.Lock()
	b.n.receiver = drive
	b.n.cfg.Destinations = map[string]string{"inbox": dest}
	b.n.mu.Unlock()
	b.n.fetchPeer(t.Context(), "alice", b.n.cfg.Peers["alice"])
	plan, err := b.n.plan(t.Context(), id, "alice")
	if err != nil || len(plan.Files) != 1 || plan.Files[0] != file {
		t.Fatal("preview", err)
	}
	job := Job{Key: "native", Works: []Work{{ID: id, Peer: "alice", Dir: dest, Label: "inbox", Digest: plan.Digest, Files: []TaskFile{{Video: file, State: "未执行"}}}}}
	rpc.match = "matched"
	if err := b.n.execute(t.Context(), &job); err == nil || drive.calls != 0 {
		t.Fatal("live match ignored")
	}
	rpc.match = "unmatched"
	if err := b.n.execute(t.Context(), &job); err != nil || drive.calls != 1 || job.Progress() != "1 / 1" {
		t.Fatal("receive", err)
	}
}

func TestPosterScope(t *testing.T) {
	a := meshTest(t)
	n := a.n
	if err := n.finishSetup("local", "https://local.example"); err != nil {
		t.Fatal(err)
	}
	n.cfg.prefs.LibraryIDs = []string{"1"}
	n.cfg.prefs.ServerID = "server"
	const id = "tv/42"
	dir := t.TempDir()
	var original bytes.Buffer
	if err := jpeg.Encode(&original, image.NewRGBA(image.Rect(0, 0, 720, 1080)), nil); err != nil {
		t.Fatal(err)
	}
	original.WriteString("private metadata")
	file := filepath.Join(dir, "poster.jpg")
	if err := os.WriteFile(file, original.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	n.own = Library{Updated: time.Now(), Titles: Book{id: {ID: id, Name: "剧"}}, itemIDs: map[string]string{id: "private-item-id"}, paths: map[string][]string{id: {dir + "/Season 1", dir}}}
	p, q := &Peer{grant: key()}, &Peer{grant: key()}
	n.cfg.Peers = map[string]*Peer{"bob": p, "carol": q}
	call := func(route, id, token string, user *sdk.User) *sdk.Response {
		headers := http.Header{}
		headers.Set("X-NovaMesh-Token", token)
		return a.serve(nil, &sdk.Request{Path: meshPath + route, Method: "GET", Header: headers, User: user, Query: url.Values{"id": {id}}, Context: t.Context()})
	}
	admin := &sdk.User{IsAdmin: true}
	if call("/poster", id, p.grant, nil).Status != 401 || call("/poster", id, "", &sdk.User{}).Status != 403 || call("/v1/poster", id, "", admin).Status != 401 || call("/v1/poster", id, p.grant, nil).Status != 404 {
		t.Fatal("poster auth defaults")
	}
	before := call("/v1/catalog", id, p.grant, nil)
	set := func(allowed bool) {
		form := url.Values{"peer": {"bob"}, "policyKey": {n.policyKey("bob")}}
		if allowed {
			form.Set("posters", "on")
		}
		res := a.serve(nil, &sdk.Request{Context: t.Context(), User: admin, Method: "POST", Path: meshPath + "/share/policy", Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, Body: []byte(form.Encode())})
		if res.Status != 200 || n.cfg.policy("bob").Posters != allowed {
			t.Fatal("policy update failed")
		}
	}
	set(true)
	after := call("/v1/catalog", id, p.grant, nil)
	if before.Header.Get("ETag") == after.Header.Get("ETag") || bytes.Contains(after.Body, []byte(dir)) || bytes.Contains(after.Body, []byte("private-item-id")) || !bytes.Contains(after.Body, []byte(`"Posters":true`)) {
		t.Fatal("incorrect catalog or ETag")
	}
	if call("/v1/poster", id, q.grant, nil).Status != 404 || call("/v1/poster", "tv/43", p.grant, nil).Status != 404 || call("/poster", file, "", admin).Status != 404 {
		t.Fatal("wrong audience or title")
	}
	for _, r := range []*sdk.Response{call("/poster", id, "", admin), call("/v1/poster", id, p.grant, nil)} {
		cfg, err := jpeg.DecodeConfig(bytes.NewReader(r.Body))
		if r.Status != 200 || r.Header.Get("Content-Type") != "image/jpeg" || err != nil || cfg.Width != 360 || cfg.Height != 540 || bytes.Contains(r.Body, []byte("private metadata")) {
			t.Fatal("invalid thumbnail", r.Status, err)
		}
	}
	set(false)
	if call("/v1/poster", id, p.grant, nil).Status != 404 {
		t.Fatal("revoke did not take effect")
	}
	if err := os.Rename(file, file+".bak"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(file+".bak", file); err != nil {
		t.Fatal(err)
	}
	if call("/poster", id, "", admin).Status != 404 {
		t.Fatal("followed a symlink")
	}
}

func TestSetupGuide(t *testing.T) {
	a := meshTest(t)
	var manifest struct {
		Tasks []struct {
			Key             string
			DefaultEnabled  bool
			DefaultTriggers []json.RawMessage
		}
	}
	if err := json.Unmarshal(meshManifest, &manifest); err != nil {
		t.Fatal(err)
	}
	registered := a.plugin().Tasks
	guide := registered["SetupGuide"]
	if len(manifest.Tasks) != len(registered) || guide == nil {
		t.Fatal("task registration")
	}
	for _, task := range manifest.Tasks {
		if registered[task.Key] == nil || task.Key == "SetupGuide" && (!task.DefaultEnabled || len(task.DefaultTriggers) > 0) || task.Key == "CatalogSync" && task.DefaultEnabled {
			t.Fatal("unexpected default task", task.Key)
		}
	}
	n := a.n
	n.hostCatalog = nil // A guide must work without media RPCs or a network connection.
	check := func(want string) {
		t.Helper()
		msg, err := guide(nil, nil)
		if err != nil || !strings.Contains(msg, want) {
			t.Fatalf("want %q, got %q (%v)", want, msg, err)
		}
		for _, secret := range []string{"fixture-host", "hidden.invalid", "hidden-title", "hidden-error", "hidden-peer", "private-key", n.cfg.Name} {
			if strings.Contains(msg, secret) {
				t.Fatal("guide disclosed private information")
			}
		}
		if n.refreshCancel != nil || len(a.dirty) > 0 {
			t.Fatal("setup check started work")
		}
	}
	check("主机名")
	if err := n.finishSetup("fixture-host", "https://hidden.invalid"); err != nil {
		t.Fatal(err)
	}
	check("勾选")
	n.cfg.prefs.ServerID, n.cfg.prefs.LibraryIDs = "server", []string{"1"}
	check("刷新清单")
	n.own = Library{Titles: Book{"movie/12": {"movie/12", "hidden-title", 2022}}, Updated: time.Now()}
	check("邀请链接")
	n.cfg.Peers = map[string]*Peer{"hidden-peer": {Endpoint: Endpoint{token: "private-key"}}}
	n.status["hidden-peer"] = "hidden-error"
	check("同步好友")
	delete(n.status, "hidden-peer")
	n.peers["hidden-peer"] = n.own
	check("手动同步")
	check("片库差异")
	n.receiver = &fixtureDrive{}
	check("接收目录")
}

func TestTaskFragmentsWithoutHXHeader(t *testing.T) {
	a := meshTest(t)
	if err := a.n.finishSetup("home", "https://home.example"); err != nil {
		t.Fatal(err)
	}
	job := Job{Key: "demo", State: "排队中", Created: time.Now(), Works: []Work{{ID: "movie/13", Name: "示例电影", QueueScope: "scope"}}}
	s := &a.n.tasks
	if err := s.update(job); err != nil {
		t.Fatal(err)
	}
	s.queue = []Job{job}
	call := func(method, path string, q url.Values) string {
		t.Helper()
		res := a.serve(nil, &sdk.Request{Context: t.Context(), Method: method, Path: meshPath + path, User: &sdk.User{IsAdmin: true}, Header: http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}, Query: q, Body: []byte("key=demo")})
		if res.Status != 200 {
			t.Fatal(res.Status)
		}
		return string(res.Body)
	}
	if html := call("GET", "/tasks", nil); !strings.Contains(html, "</html>") || !strings.Contains(html, "/tasks?partial=1") {
		t.Fatal("missing polling link")
	}
	if html := call("GET", "/tasks", url.Values{"partial": {"1"}}); strings.Contains(html, "</html>") || !strings.Contains(html, "排队中") {
		t.Fatal("full page in polling fragment")
	}
	if html := call("POST", "/tasks/cancel", nil); strings.Contains(html, "</html>") || !strings.Contains(html, "已取消排队") || strings.Contains(html, "partial=1") {
		t.Fatal("invalid cancellation fragment")
	}
}

func TestFriendCountsMatchBoard(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	a.peers["bob"] = b.own
	w := httptest.NewRecorder()
	a.showFriends(w, "", true)
	if !strings.Contains(w.Body.String(), "本机缺少 2 部") || !strings.Contains(w.Body.String(), "好友缺少 3 部") {
		t.Fatal("friend totals must count a series with gaps once")
	}
	if strings.Contains(w.Body.String(), "view=give") {
		t.Fatal("obsolete link")
	}
	for _, route := range []string{"/", "/?peer=bob"} {
		count := 2
		view := httptest.NewRecorder()
		a.routes().ServeHTTP(view, httptest.NewRequest("GET", route, nil))
		if strings.Contains(view.Body.String(), "view=give") || strings.Contains(view.Body.String(), "待补") || !strings.Contains(view.Body.String(), "对比统计") {
			t.Fatal("obsolete view or missing statistics")
		}
		p := a.page(httptest.NewRequest("GET", route, nil))
		if p.Total != count || p.Missing != 1 || p.WholeSeries() != 0 {
			t.Fatalf("wrong totals for %s: %d, gaps %d", route, p.Total, p.Missing)
		}
	}
}

func TestNativeAndPeerArtwork(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	const id = "tv/30"
	a.own.itemIDs = map[string]string{id: "local123"}
	b.own.itemIDs = map[string]string{id: "private456"}
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "poster.jpg"))
	if err != nil {
		t.Fatal(err)
	}
	if err := jpeg.Encode(f, image.NewRGBA(image.Rect(0, 0, 120, 180)), nil); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	b.own.paths = map[string][]string{id: {dir}}
	if err := b.cfg.setPolicy("alice", Policy{Episodes: true, Posters: true}); err != nil {
		t.Fatal(err)
	}
	a.fetchPeer(t.Context(), "bob", a.cfg.Peers["bob"])
	board := httptest.NewRecorder()
	a.routes().ServeHTTP(board, httptest.NewRequest("GET", "/?filter=episodes", nil))
	html := board.Body.String()
	if !strings.Contains(html, `src="/emby/Items/local123/Images/Primary?`) || !strings.Contains(html, `data-fallback="/novamesh/poster?`) || strings.Contains(html, "private456") || strings.Contains(html, "#ZgotmplZ") {
		t.Fatal("native artwork or scoped fallback did not render")
	}
	poster := func() int {
		w := httptest.NewRecorder()
		a.poster(w, httptest.NewRequest("GET", "/poster?id=tv/30&peer=bob", nil))
		return w.Code
	}
	if poster() != 200 {
		t.Fatal("fallback missing")
	}
	if err := b.cfg.setPolicy("alice", Policy{Episodes: true}); err != nil {
		t.Fatal(err)
	}
	if poster() != 404 {
		t.Fatal("sender must re-check permission even for an old receiver snapshot")
	}
}

func TestRenderFailureIsVisible(t *testing.T) {
	w := httptest.NewRecorder()
	render(w, "missing-template", "private")
	if w.Code != 500 || strings.Contains(w.Body.String(), "private") {
		t.Fatal("silent or sensitive rendering error")
	}
}
