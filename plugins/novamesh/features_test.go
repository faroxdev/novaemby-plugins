package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

func TestOverflowOnlyMovesFreshSelections(t *testing.T) {
	if foldedName("Σ.S01E02.mkv") != foldedName("ς.s01e02.MKV") {
		t.Fatal("non-ASCII target collision")
	}
	b, dst := seriesFixture(t)
	b.tasks.paused = nil
	j := Job{Key: "k", Submission: "group", State: "执行中", Created: time.Now(), Works: []Work{
		{ID: "movie/1", Files: []TaskFile{{State: "已核验", Video: file}}},
		{ID: "tv/30", Peer: "alice", QueueScope: "same", Label: "待整理"},
	}}
	total := 1500
	if err := b.runWork(t.Context(), &j, &j.Works[1], &total, map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	next := j.splitOverflow()
	if len(j.Works) != 1 || len(next.Works) != 1 || next.Works[0].ID != "tv/30" || next.Works[0].overflow || next.Submission != "group" || !next.Active() || dst.calls != 0 {
		t.Fatal(j, next)
	}
	if err := b.tasks.persist(j, next); err != nil || len(b.tasks.pending()) != 2 {
		t.Fatal(err, b.tasks.list)
	}
}

func TestVersionRuleFiltersAndPicks(t *testing.T) {
	rule, e := readRule(url.Values{"best": {"on"}, "order": {"1080p, 4K 720p 未知"}, "range": {"DV"}, "edition": {"WEB-DL"}, "priority": {"bob alice"}, "maxGiB": {"4"}})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = readRule(url.Values{"order": {rule.Order}, "priority": {"bob bob"}}); e == nil {
		t.Fatal("duplicate priority accepted")
	}
	files := []Video{
		{Name: "A.S01E01.4K.DV.mkv", Size: 1 << 30},
		{Name: "A.S01E01.1080p.HDR.WEB-DL.mkv", Size: 2 << 30},
		{Name: "A.S01E01.1080p.DV.Remux.mkv", Size: 3 << 30},
		{Name: "A.S01E01.1080p.DoVi.WEB-DL.mkv", Size: 4 << 30},
		{Name: "A.S01E02.4K.mkv", Size: 5 << 30},
		{Name: "A.S01E02.720p.mkv", Size: 1 << 30},
	}
	w := Work{ID: "tv/42", Rule: rule}
	if got := w.selectFiles(files); !slices.Equal(got, []Video{files[3], files[5]}) {
		t.Fatal(got)
	}
	w.ID = "movie/1"
	if got := w.selectFiles(files); !slices.Equal(got, files[3:4]) {
		t.Fatal(got)
	}
	w.Quality = "4K"
	if got := w.selectFiles(files); !slices.Equal(got, files[:1]) {
		t.Fatal(got)
	}
	w.Quality = ""
	w.Rule = VersionRule{}
	if len(w.selectFiles(files)) != len(files) {
		t.Fatal("legacy defaults no longer transfer every version")
	}
}

func seriesFixture(t *testing.T) (*node, *fixtureDrive) {
	t.Helper()
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	b.cfg.prefs.IndexEpisodes = true
	b.hostCatalog = sdkCatalog{&testCatalog{match: "matched"}}
	b.peers["alice"] = a.own
	b.cfg.Peers["carol"] = &Peer{Endpoint: Endpoint{URL: "https://carol.example.invalid/novamesh"}, grant: key()}
	b.peers["carol"] = Library{Updated: time.Now(), Titles: a.own.Titles, Episodes: map[string][]int{"tv/30": {1001, 1002, 1004}}}
	for name, lib := range b.peers {
		lib.Offers = map[string]bool{"tv/30": true}
		b.peers[name] = lib
	}
	b.tasks.paused = make(chan struct{})
	return b, dst
}

func TestJointPlanConfirmation(t *testing.T) {
	b, dst := seriesFixture(t)
	b.cfg.prefs.Rule = VersionRule{Priority: "carol alice"}
	client = &http.Client{Transport: manifestTransport(func(r *http.Request) (*http.Response, error) {
		files := []Video{{Name: "alice.S01E02.1080p.mkv", Size: 2 << 30, SHA1: file.SHA1}, {Name: "alice.S02E01.1080p.mkv", Size: 2 << 30, SHA1: file.SHA1}}
		if strings.Contains(r.URL.Host, "carol") {
			files = []Video{{Name: "carol.S01E02.1080p.mkv", Size: 1 << 30, SHA1: file.SHA1}, {Name: "carol.S01E04.4K.mkv", Size: 5 << 30, SHA1: file.SHA1}}
		}
		x, _ := json.Marshal(files)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(x))), Header: http.Header{}}, nil
	})}
	const peers = "alice,carol"
	v, err := b.buildPlan(t.Context(), "tv/30", peers, true, "", b.versionRule())
	if err != nil || len(v.Files) != 3 || v.Total != 8<<30 || v.Default != "待整理" {
		t.Fatal(v, err)
	}
	post := func(route string, form url.Values) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", route, strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		b.transfer(w, r)
		return w
	}
	form := url.Values{"id": {v.ID}, "peer": {peers}, "target": {v.Default}, "quality": {""}}
	if out := post("/queue", form); !strings.Contains(out.Body.String(), "先预览") || len(b.tasks.queue) > 0 {
		t.Fatal(out.Body.String())
	}
	for i, f := range v.Files {
		if v.From(f) != strings.Split(f.Name, ".")[0] {
			t.Fatal("wrong sender", f, v.From(f))
		}
		form.Set(fmt.Sprintf("file_0_%d", i), "on")
	}
	form.Set("digest", v.Digest)
	b.cfg.prefs.Rule.Priority = "alice carol"
	if out := post("/receive", form); !strings.Contains(out.Body.String(), "重新预览") || len(b.tasks.queue) > 0 {
		t.Fatal(out.Body.String())
	}
	b.cfg.prefs.Rule.Priority = "carol alice"
	if out := post("/receive", form); out.Header().Get("HX-Redirect") == "" || len(b.tasks.queue) != 1 {
		t.Fatal(out.Body.String())
	}
	b.tasks.paused = nil
	b.work()
	if dst.calls != 3 {
		t.Fatal(dst.calls, b.tasks.list)
	}
	for _, j := range b.tasks.list {
		if j.State != "待入库" {
			t.Fatal(j)
		}
		for _, f := range j.Works[0].Files {
			if f.Peer != v.From(f.Video) || f.State != "已核验" {
				t.Fatal(f)
			}
		}
	}
	b.arrivals = map[string][]int{v.ID: {1002, 1004}}
	after, e := b.buildPlan(t.Context(), v.ID, peers, true, "", b.versionRule())
	if e != nil || after.raw != v.raw || len(after.Files) != 1 || after.From(after.Files[0]) != "alice" {
		t.Fatal(after, e)
	}
}

func TestSubscriptionConsentAndReplay(t *testing.T) {
	b, _ := seriesFixture(t)
	const id = "tv/30"
	f := url.Values{"op": {"save"}, "id": {id}, "peer": {"alice"}, "mode": {"notify"}}
	if err := b.saveWatch(f); err != nil {
		t.Fatal(err)
	}
	b.dispatchWatches(b.cfg.Peers)
	rows := b.watchView(id).Rows
	if len(b.tasks.queue) > 0 || len(rows) != 1 || rows[0].Ready || !slices.Equal(rows[0].Gaps, []int{1002, 2001}) {
		t.Fatal(rows)
	}
	f.Set("target", "待整理")
	f.Set("mode", "confirm")
	if err := b.saveWatch(f); err == nil {
		t.Fatal("stale replacement")
	}
	f.Set("key", rows[0].Key)
	if err := b.saveWatch(f); err != nil {
		t.Fatal(err)
	}
	b.dispatchWatches(b.cfg.Peers)
	current := b.cfg.prefs.Watches[id]
	if len(b.tasks.queue) != 0 || !b.watchRow(id, current).Ready {
		t.Fatal("confirmation bypassed")
	}
	f.Set("key", current.Key)
	f.Set("mode", "auto")
	if err := b.saveWatch(f); err == nil {
		t.Fatal("missing consent")
	}
	f.Set("consent", "on")
	if err := b.saveWatch(f); err != nil {
		t.Fatal(err)
	}
	b.dispatchWatches(map[string]*Peer{"carol": b.cfg.Peers["carol"]})
	if len(b.tasks.queue) > 0 {
		t.Fatal("unrelated sync triggered writes")
	}
	b.dispatchWatches(b.cfg.Peers)
	if len(b.tasks.queue) != 1 {
		t.Fatal(b.changes)
	}
	w := b.tasks.queue[0].Works[0]
	if !w.Rule.Best || !slices.Equal(w.Only, []int{1002, 2001}) || !b.watchValid(&w) {
		t.Fatal(w)
	}
	clear(b.tasks.list)
	b.tasks.queue = nil
	if err := b.cfg.loadProfile(); err != nil {
		t.Fatal(err)
	}
	b.dispatchWatches(b.cfg.Peers)
	if len(b.tasks.queue) != 0 {
		t.Fatal("replayed an episode with no history")
	}
	b.peers["alice"].Episodes[id] = []int{1001, 1002, 1005, 2001}
	b.dispatchWatches(b.cfg.Peers)
	if len(b.tasks.queue) != 1 || !slices.Equal(b.tasks.queue[0].Works[0].Only, []int{1005}) {
		t.Fatal(b.tasks.queue)
	}
	b.cfg.prefs.Rule.MaxGiB = 1
	if b.watchValid(&w) {
		t.Fatal("old subscription can still write")
	}
	if err := b.saveWatch(url.Values{"id": {id}, "op": {"hide"}, "peer": {"alice"}}); err == nil {
		t.Fatal("cannot silently hide subscriptions")
	}
}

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

func TestProgressRecoveryAndReports(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	var s taskStore
	if err := s.open(path); err != nil {
		t.Fatal(err)
	}
	j := Job{Key: "secret", Submission: "also-secret", State: "执行中", Works: []Work{
		{ID: "movie/1", Receipt: "已入库"},
		{ID: "tv/2", Name: "privateName", Dir: "/hidden", Peer: "privateNode", Files: []TaskFile{{Video: file, State: "未执行"}, {Video: file, State: "未执行"}}},
	}}
	if err := s.update(j); err != nil {
		t.Fatal(err)
	}
	w := &j.Works[1]
	for i, state := range []string{"已核验", "核验中"} {
		w.Files[i].State = state
		if i == 0 {
			w.Files[i].Checked = time.Now()
		}
		if err := s.fileProgress(&j, w, i); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	n := &node{}
	if err := n.tasks.open(path); err != nil {
		t.Fatal(err)
	}
	defer n.tasks.db.Close()
	x := n.tasks.list[j.Key]
	if x.State != "待核对" || x.Works[1].Files[1].State != "未确认" || !x.Works[1].Files[0].Checked.Equal(w.Files[0].Checked) || len(n.tasks.queue) > 0 {
		t.Fatal(x)
	}
	var v taskView
	v.build([]Job{x}, httptest.NewRequest("GET", "/tasks?group=1&q=privatenode", nil))
	if len(v.Blocks) != 1 || v.Stats.Works != 1 || v.Stats.Rate() != "50.0%" || v.Stats.Bytes != file.Size {
		t.Fatal(v)
	}
	out := httptest.NewRecorder()
	n.jobPage(out, httptest.NewRequest("GET", "/tasks?report=1", nil))
	if !json.Valid(out.Body.Bytes()) || strings.Contains(out.Body.String(), "private") || strings.Contains(out.Body.String(), file.SHA1) || strings.Contains(out.Body.String(), "secret") {
		t.Fatal(out.Body.String())
	}
	n.tasks.clearDone("stale")
	if len(n.tasks.list[j.Key].Works) != 2 {
		t.Fatal("ignored revision")
	}
	n.tasks.clearDone(fmt.Sprint(n.tasks.revision))
	y := n.tasks.list[j.Key]
	if len(y.Works) != 1 || y.Works[0].ID != "tv/2" {
		t.Fatal(y)
	}
	var count int
	if err := n.tasks.db.QueryRow("SELECT count(*) FROM file_progress").Scan(&count); err != nil || count != 0 {
		t.Fatal(err, count)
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
