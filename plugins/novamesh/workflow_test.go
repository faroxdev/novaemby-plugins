package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type fixtureDrive struct {
	tree  map[string][]*pb.Entry
	calls int
	stop  int
}

func (d *fixtureDrive) List(ctx context.Context, dir string) ([]*pb.Entry, error) {
	return d.tree[dir], ctx.Err()
}
func fixtureEntry(v Video) *pb.Entry {
	return &pb.Entry{FileType: 1, Name: v.Name, Size: v.Size, Hashes: map[uint32]string{2: v.SHA1}}
}
func (d *fixtureDrive) One(_ context.Context, dest string, v Video, _ pieceFetcher) error {
	d.calls++
	if d.calls == d.stop {
		return errors.New("CD2 请求原片字节")
	}
	dir := filepath.Dir(dest)
	v.Name = filepath.Base(dest)
	d.tree[dir] = append(d.tree[dir], fixtureEntry(v))
	return nil
}

func fixtureNode(t *testing.T, n *node, other *node) *fixtureDrive {
	t.Helper()
	d := &fixtureDrive{tree: map[string][]*pb.Entry{
		"/":                  {{Directory: true, Name: "网盘"}},
		"/网盘":                {{Directory: true, Name: "电影"}, {Directory: true, Name: "收件箱"}},
		"/网盘/电影":             {{Directory: true, Name: "星港来信 (2025)"}, {Directory: true, Name: "蓝色钟楼 (2023)"}},
		"/网盘/电影/星港来信 (2025)": {fixtureEntry(Video{"星港来信.2025.1080p.mkv", 2 << 30, file.SHA1})},
		"/网盘/电影/蓝色钟楼 (2023)": {fixtureEntry(Video{"蓝色钟楼.2023.2160p.mp4", 6 << 30, file.SHA1})},
	}}

	n.cfg.Destinations = map[string]string{"待整理": "/网盘/收件箱"}
	n.cfg.prefs = Profile{ServerID: "server", LibraryIDs: []string{"7"}, Alias: n.cfg.Name, PublicURL: n.cfg.PublicURL, Movie: "待整理", Minutes: 60, Roots: []string{"/网盘/电影"}, Dirs: n.cfg.Destinations}
	n.cfg.Peers[other.cfg.Name] = &Peer{Endpoint: Endpoint{URL: other.cfg.PublicURL, token: fingerprint(n.cfg.Name)}, grant: fingerprint(other.cfg.Name)}
	n.own = Library{Updated: time.Now(), Titles: Book{
		"movie/11": {"movie/11", "星港来信", 2025},
		"movie/81": {"movie/81", "蓝色钟楼", 2023},
		"tv/30":    {"tv/30", "夏末航线", 2024},
	}, paths: map[string][]string{"movie/11": {"/emby/strm/电影/星港来信 (2025)"}, "movie/81": {"/emby/strm/电影/蓝色钟楼 (2023)"}}, Episodes: map[string][]int{"tv/30": {1001, 1002, 2001}}}
	if n.cfg.Name == "bob" {
		n.own = Library{Updated: time.Now(), Titles: Book{"tv/30": {"tv/30", "夏末航线", 2024}, "movie/22": {"movie/22", "本地示例", 2021}}, Episodes: map[string][]int{"tv/30": {1001, 1003}}}
	}
	n.peers = map[string]Library{}
	n.source = d
	n.receiver = d
	return d
}
func TestMapping(t *testing.T) {
	a, b := pairNodes(t)
	d := fixtureNode(t, a, b)
	p := a.cfg.prefs
	row, err := infer(t.Context(), d, p, a.own)
	if err != nil || row.STRM || row.Mapping != (Mapping{"/emby/strm/电影", "/网盘/电影"}) {
		t.Fatal(row, err)
	}
	p.Rules = []Mapping{row.Mapping, {"/emby/strm/电影/例外", "/网盘/电影/重映"}}
	if g := suggestedDirs(p, []string{"/emby/strm/电影/例外", "/emby/strm/电影/例外/一", "/emby/strm/电影/../私密", "/emby/strm/电影2/二", "/网盘/电影外/三"}); !slices.Equal(g, []string{"/网盘/电影/重映/一"}) {
		t.Fatal(g)
	}
	p.Roots = []string{"/网盘/电影", "/二号/电影"}
	if _, err := infer(t.Context(), d, p, a.own); err == nil {
		t.Fatal("ambiguous roots should require confirmation")
	}
}
func TestFriendScope(t *testing.T) {
	a, b := pairNodes(t)
	d := fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	a.cfg.prefs.Rules = []Mapping{{"/emby/strm/电影", "/网盘/电影"}}
	a.cfg.Peers["third"] = &Peer{grant: fingerprint("third")}
	a.fetchPeer(t.Context(), "bob", a.cfg.Peers["bob"])
	h := a.routes()

	post := func(route string, f url.Values) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", route, strings.NewReader(f.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("HX-Request", "true")

		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		return w
	}
	form := url.Values{"peer": {"bob"}, "id": {"movie/11"}}
	hidden := func(html, k string) string {
		_, tail, ok := strings.Cut(html, `name="`+k+`" value="`)
		if !ok {
			t.Fatal(html)
		}
		v, _, _ := strings.Cut(tail, `"`)
		return v
	}
	html := post("/share/open", form).Body.String()
	form.Set("formKey", hidden(html, "formKey"))
	dir := hidden(html, "source")
	if dir != "/网盘/电影/星港来信 (2025)" {
		t.Fatal(dir)
	}
	form.Set("source", "/网盘/电影外/私密")
	if !strings.Contains(post("/share/review", form).Body.String(), "超出") {
		t.Fatal("root escape")
	}
	form.Set("source", dir)
	form.Set("seal", hidden(post("/share/review", form).Body.String(), "seal"))
	d.tree[dir][0].Size++
	if post("/share/grant", form).Header().Get("HX-Refresh") != "" {
		t.Fatal("file changed")
	}
	d.tree[dir][0].Size--
	if w := post("/share/grant", form); w.Header().Get("HX-Refresh") != "true" {
		t.Fatal(w.Body)
	}
	peer := b.cfg.Peers["alice"]
	b.fetchPeer(t.Context(), "alice", peer)
	if l := b.peers["alice"]; l.Episodes != nil || !l.Offers["movie/11"] || l.Quality["movie/11"] != "1080p" {
		t.Fatal(l)
	}
	if w := post("/share/policy", url.Values{"peer": {"bob"}, "policyKey": {a.policyKey("bob")}, "episodes": {"on"}, "movie": {"待整理"}}); w.Header().Get("HX-Refresh") != "true" {
		t.Fatal(w.Body)
	}
	b.fetchPeer(t.Context(), "alice", peer)
	if page := b.page(httptest.NewRequest("GET", "/", nil)); page.Movies != 2 || page.Missing != 1 {
		t.Fatal(page)
	}
	if page := b.comparison("alice"); page.Theirs.Movies != 1 || page.TheirShows != 1 {
		t.Fatal(page)
	}
	third := &Peer{Endpoint: Endpoint{URL: a.cfg.PublicURL, token: fingerprint("third")}}
	var cat Library
	if e := remote(t.Context(), third, "/v1/catalog", &cat); e != nil || len(cat.Offers) != 0 || len(cat.Episodes) != 0 {
		t.Fatal(e, cat)
	}
	var raw json.RawMessage
	route := "/v1/manifest?id=movie/11"
	if remote(t.Context(), third, route, &raw) == nil || remote(t.Context(), peer, route, &raw) != nil || strings.Contains(string(raw), "网盘") {
		t.Fatal("scope leak")
	}
	d.tree[dir][0].Size++
	if remote(t.Context(), peer, route, &raw) == nil {
		t.Fatal("changed source")
	}
	d.tree[dir][0].Size--
	c := a.cfg
	if c.loadProfile() != nil || len(c.policy("bob").Shares) != 1 {
		t.Fatal("restore profile")
	}
	old := c.prefs
	old.Rules = nil
	old.Roots = nil
	if c.saveProfile(old) == nil {
		t.Fatal("active policy ignored")
	}
	post("/share/revoke", form)
	if remote(t.Context(), peer, route, &raw) == nil {
		t.Fatal("still shared")
	}
	c.Peers = map[string]*Peer{}
	if e := c.saveProfile(old); e != nil {
		t.Fatal(e)
	}
}
func TestKnownGaps(t *testing.T) {
	files := []Video{{Name: "S01E01.mkv"}, {Name: "S01E02.mkv"}, {Name: "S01E03.mkv"}, {Name: "S01E04-E05.mkv"}, {Name: "S02E02.mkv"}}
	got, err := filesForGap([]int{1001, 1002}, []int{1001, 1003, 1004}, files)
	if err != nil || len(got) != 1 || got[0].Name != "S01E03.mkv" {
		t.Fatal("offered files do not match the gap", got, err)
	}
	if _, err := filesForGap([]int{1001}, []int{1001, 2001}, files); err == nil {
		t.Fatal("missing episode must match an explicit file")
	}

	if diffEpisodes(nil, []int{1001, 1999}) != nil || !slices.Equal(diffEpisodes([]int{1001}, []int{1001, 1999}), []int{1999}) {
		t.Fatal("invented gap")
	}
	for _, s := range []string{"S01E1080", "S01E7506", "S00E01", "S01E02E03", "S01E02-03", "S01E02.E03", "S01E02-S01E04", "E03", "S01E02_3"} {
		if episodeOf(s+".mkv") != 0 {
			t.Error(s)
		}
	}
	if episodeOf("剧.S01E03.1080p.mkv") != 1003 {
		t.Fatal("valid file")
	}
}

func TestBatchIsolatesFailureAndRestarts(t *testing.T) {
	a, b := pairNodes(t)
	src := fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	dst.stop = 4
	for i := 1; i <= 13; i++ {
		fileName := fmt.Sprintf("夏末航线.S01E%02d.1080p.mkv", i)
		src.tree["/网盘/剧集"] = append(src.tree["/网盘/剧集"], fixtureEntry(Video{fileName, 1 << 30, file.SHA1}))
	}
	testShares(a, "bob", map[string]string{"tv/30": "/网盘/剧集", "movie/11": "/网盘/电影/星港来信 (2025)"})
	delete(b.own.Titles, "tv/30")
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	j := Job{Key: "batch", State: "排队中", Created: time.Now()}
	for _, id := range []string{"tv/30", "movie/11"} {
		plan, e := b.plan(t.Context(), id, "alice")
		if e != nil {
			t.Fatal(e)
		}
		w := Work{ID: id, Name: plan.Name, Peer: plan.Peer, Dir: "/网盘/收件箱", Label: "待整理", Digest: plan.Digest}
		for _, f := range plan.Files {
			w.Files = append(w.Files, TaskFile{Video: f, State: "未执行"})
		}
		j.Works = append(j.Works, w)
	}
	db := filepath.Join(t.TempDir(), "tasks.db")
	if e := b.tasks.open(db); e != nil {
		t.Fatal(e)
	}
	if e := b.enqueue(j); e != nil {
		t.Fatal(e)
	}
	for until := time.Now().Add(5 * time.Second); ; {
		b.tasks.mu.Lock()
		working := b.tasks.working
		b.tasks.mu.Unlock()
		if !working {
			break
		}
		if time.Now().After(until) {
			t.Fatal("worker stuck")
		}
		time.Sleep(time.Millisecond)
	}
	got := b.tasks.list["batch"]
	if dst.calls != 5 || got.Progress() != "4 / 14" || got.State != "待核对" || got.Works[0].Files[3].State != "未确认" || got.Works[0].Files[12].State != "未执行" || got.Works[1].Files[0].State != "已核验" || got.Works[1].Problem != "" {
		t.Fatalf("started %d, state %s progress %s", dst.calls, got.State, got.Progress())
	}
	interrupted := Job{Key: "retry", State: "执行中", Works: []Work{{ID: "movie/3", Files: []TaskFile{{State: "核验中"}, {State: "未执行"}}}}}
	if e := b.tasks.update(interrupted); e != nil {
		t.Fatal(e)
	}
	ok := Job{Key: "done", State: "待入库", Works: []Work{{ID: "tv/30", Files: []TaskFile{{Video: Video{Name: "S01E03.mkv"}, State: "已核验"}}}}}
	if e := b.tasks.update(ok); e != nil {
		t.Fatal(e)
	}
	if b.enqueue(ok) == nil {
		t.Fatal("duplicate pending")
	}
	b.tasks.db.Close()
	var store taskStore
	if e := store.open(db); e != nil {
		t.Fatal(e)
	}
	defer store.db.Close()
	if store.list["batch"].State != "待核对" || store.list["retry"].Works[0].Files[0].State != "未确认" || store.list["retry"].State != "待核对" || len(store.queue) > 0 || store.working {
		t.Fatal("replayed interrupted job")
	}
	lib := a.own
	lib.Updated = time.Now()
	store.reconcile(lib)
	if store.list["done"].State != "待入库" {
		t.Fatal("episode not yet seen")
	}
	lib.Episodes["tv/30"] = []int{1001, 1002, 1003}
	store.reconcile(lib)
	if store.list["done"].State != "已入库" {
		t.Fatal("missing confirmation")
	}
}

func testShares(n *node, peer string, dirs map[string]string) {
	p := Policy{Shares: map[string]Share{}}
	for id, d := range dirs {
		p.Shares[id] = Share{Dirs: []string{d}}
	}
	n.cfg.prefs.Policies = map[string]Policy{policyID(peer, n.cfg.Peers[peer]): p}
}
func TestRetrySelection(t *testing.T) {
	a, b := pairNodes(t)
	src := fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	dir := "/网盘/剧集"
	for _, ep := range []string{"01", "02", "03", "04-S01E05"} {
		src.tree[dir] = append(src.tree[dir], fixtureEntry(Video{"剧.S01E" + ep + ".mkv", 11, file.SHA1}))
	}
	testShares(a, "bob", map[string]string{"tv/30": dir})
	delete(b.own.Titles, "tv/30")
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	v, e := b.plan(t.Context(), "tv/30", "alice")
	if e != nil || len(v.Files) != 3 {
		t.Fatal(v.Files, e)
	}
	j := Job{Key: "prior", State: "已停止", Works: []Work{{ID: "tv/30", Peer: "alice", Label: "待整理", Dir: "/网盘/收件箱", Files: []TaskFile{{Video: v.Files[0], State: "已核验"}, {Video: v.Files[2], State: "未执行"}}}}}
	if e := b.tasks.update(j); e != nil {
		t.Fatal(e)
	}
	h := b.routes()
	r := httptest.NewRequest("POST", "/preview", strings.NewReader(url.Values{"id": {"tv/30"}, "peer": {"alice"}, "previous": {j.Key}}.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("HX-Request", "true")

	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	out := w.Body.String()
	if !strings.Contains(out, `name="file_0_2"`) || strings.Contains(out, "E01.mkv") || strings.Contains(out, "E02.mkv") || !strings.Contains(out, "E03.mkv") {
		t.Fatal(out)
	}
}

func TestLegacyBatchErrorStaysOnFailedWork(t *testing.T) {
	j := Job{Key: "old", State: "待核对", Message: "《甲》 · CD2 校验失败", Works: []Work{
		{ID: "movie/1", Name: "甲", Problem: "CD2 校验失败", Files: []TaskFile{{State: "未确认"}}},
		{ID: "movie/2", Name: "乙", QueueScope: "pending"},
	}}
	var view taskView
	view.build([]Job{j}, httptest.NewRequest("GET", "/tasks", nil))
	rows := view.Blocks[0].Rows
	if !strings.Contains(rows[0].Reason, "CD2 校验失败") || strings.Contains(rows[1].Reason, "甲") || strings.Contains(rows[1].Reason, "校验") || rows[1].LabelState != "未读取清单" || view.Reasons["校验"] != 1 {
		t.Fatalf("incorrect per-work errors: %+v", rows)
	}
}
