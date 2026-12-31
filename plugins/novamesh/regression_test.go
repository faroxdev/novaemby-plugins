package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

func TestReviewQuality(t *testing.T) {
	app, _, _ := sharingApp(t)
	n := app.n
	adminRequest(t, app, "/share/policy", url.Values{"peer": {"bob"}, "policyKey": {n.policyKey("bob")}, "fileLibrary": {"films"}})
	waitForCatalog(t, n)
	get := func(route string, v any) {
		h := http.Header{}
		h.Set("X-NovaMesh-Token", n.cfg.Peers["bob"].grant)
		u, _ := url.Parse(route)
		r := app.serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + u.Path, Query: u.Query(), Header: h})
		if r.Status != 200 || json.Unmarshal(r.Body, v) != nil {
			t.Fatal(r.Status)
		}
	}
	var l Library
	var files []Video
	get("/v1/catalog", &l)
	get("/v1/manifest?id=movie/11", &files)
	id := "movie/11"
	if !l.Offers[id] || len(files) != 2 {
		t.Fatal("bad fixture")
	}
	for _, q := range []string{"", "4K", "未知"} {
		p := Page{Quality: q}
		p.fillRows(Library{}, []boardPeer{{name: "home", library: l, gaps: map[string][]int{id: nil}}}, nil)
		if p.Pickable != 1 || qualities(files) != "4K / 未知" || l.Quality[id] != "" {
			t.Fatal("quality behavior changed", q, p.Pickable, l.Quality[id])
		}
		t.Logf("manifest=%s, published=%q, filter=%q, pickable=%d", qualities(files), l.Quality[id], q, p.Pickable)
	}
}

func TestReviewConflict(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	testShares(a, "bob", map[string]string{"movie/11": "/网盘/电影/星港来信 (2025)"})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	b.cfg.Peers["other"] = &Peer{Endpoint: Endpoint{URL: "https://other.example/novamesh"}}
	b.peers["other"] = Library{Updated: time.Now(), Titles: Book{"movie/11": {"movie/11", "星港来信", 2015}}}
	for _, peer := range []string{"", "alice"} {
		pg := b.page(httptest.NewRequest("GET", "/rows?select=1&filter=ready&peer="+peer, nil))
		if len(pg.Picks) != 0 {
			t.Fatal("year conflict behavior changed", pg.Picks)
		}
		t.Logf("peer=%q, picks=%+v", peer, pg.Picks)
	}
	_, err := b.transferPlan(t.Context(), "movie/11", "alice", false)
	if err == nil || !strings.Contains(err.Error(), "年份") {
		t.Fatal("admission behavior changed", err)
	}
	t.Logf("enqueue plan error=%v", err)
}
func TestReviewCorrection(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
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
	h := &eventCatalog{testCatalog: &testCatalog{}, reads: map[string]int{}, items: map[string]*sdk.Item{}}
	b.hostCatalog = sdkCatalog{h}
	app := &meshApp{n: b, items: make(chan itemEvent, 10), dirty: make(chan struct{}, 1)}
	for _, ref := range []string{"11", "81"} {
		h.items["100"] = &sdk.Item{ID: "100", LibraryID: "7", Type: "Movie", ProviderIDs: map[string]string{"Tmdb": ref}}
		app.changed(nil, sdk.Event{Name: "metadata.item_ready", Data: json.RawMessage(`{"LibraryID":"7","ItemID":"100","Type":"Movie"}`)})
		if len(app.items) == 0 {
			t.Fatal("event missing")
		}
		app.applyItems(t.Context(), map[[2]string]itemEvent{{"7", "100"}: <-app.items})
		p := b.page(httptest.NewRequest("GET", "/?type=movie", nil))
		if len(p.Rows) != 1 || p.Rows[0].ID == "movie/"+ref {
			t.Fatal("receipt behavior changed", b.arrivals)
		}
		t.Logf("host tmdb=%q, arrivals=%v, missing=%s", ref, b.arrivals, p.Rows[0].ID)
	}
}
func TestReviewCooldown(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	testShares(a, "bob", map[string]string{"movie/11": "/网盘/电影/星港来信 (2025)", "movie/81": "/网盘/电影/蓝色钟楼 (2023)"})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	j := Job{Key: "one", State: "排队中", Created: time.Now()}
	for _, id := range []string{"movie/11", "movie/81"} {
		v, err := b.transferPlan(t.Context(), id, "alice", false)
		if err != nil {
			t.Fatal(err)
		}
		j.Works = append(j.Works, Work{ID: id, Peer: v.Peer, Name: v.Name, Label: v.Default, Dir: v.Dirs[v.Default], QueueScope: v.binding})
	}
	old := client
	defer func() { client = old }()
	called := 0
	client = &http.Client{Transport: manifestTransport(func(r *http.Request) (*http.Response, error) {
		called++
		return &http.Response{StatusCode: 429, Body: http.NoBody, Header: http.Header{"Retry-After": {"60"}}}, nil
	})}
	if err := b.enqueue(j); err != nil {
		t.Fatal(err)
	}
	b.workers.Wait()
	result := b.tasks.list[j.Key]
	if b.tasks.wake != nil {
		b.tasks.wake.Stop()
	}
	if called != 1 || dst.calls != 0 || !result.Deferred || len(b.tasks.queue) != 1 || result.Works[1].RetryAt.IsZero() {
		t.Fatal("cooldown behavior changed", result)
	}
	t.Logf("http requests=%d, writes=%d, batch=%s, queue size=%d, work1=%s, work2=%s / %s", called, dst.calls, result.State, len(b.tasks.queue), result.Works[0].Problem, result.Works[1].Status(result.State), result.Works[1].Problem)
}
func TestReviewBudget(t *testing.T) {
	a, b := pairNodes(t)
	src := fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	dir := "/网盘/电影/星港来信 (2025)"
	src.tree[dir] = append(src.tree[dir], fixtureEntry(Video{"星港来信.2025.4K.mkv", 23, file.SHA1}))
	testShares(a, "bob", map[string]string{"movie/11": dir})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	v, err := b.transferPlan(t.Context(), "movie/11", "alice", false)
	if err != nil {
		t.Fatal(err)
	}
	j := Job{Key: "one", State: "执行中", Created: time.Now(), Works: []Work{{ID: v.ID, Peer: v.Peer, Name: v.Name, Label: v.Default, Dir: v.Dirs[v.Default], QueueScope: v.binding, Quality: "4K"}}}
	total := 1499
	if err := b.runWork(context.WithValue(t.Context(), workerRequest{}, true), &j, &j.Works[0], &total, map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	if total != 1500 || dst.calls != 1 || j.Works[0].Problem != "" {
		t.Fatal("file limit behavior changed", j)
	}
	t.Logf("1499 previous + 1 matching of 2, total=%d, writes=%d, reason=%s", total, dst.calls, j.Works[0].Problem)
}
func BenchmarkFileProgress(b *testing.B) {
	for _, size := range []int{1, 100, 500, 1500} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			var s taskStore
			if err := s.open(filepath.Join(b.TempDir(), "s.db")); err != nil {
				b.Fatal(err)
			}
			defer s.db.Close()
			j := Job{Key: "k", State: "执行中", Created: time.Now()}
			for k := 0; k < size; k += 500 {
				w := Work{ID: fmt.Sprintf("tv/%d", k+1), Name: "示例", Label: "待整理", Dir: "/drive", Peer: "alice"}
				for i := range min(size-k, 500) {
					name := fmt.Sprintf("Films.S01E%03d.2160p.mp4", i+1)
					w.Files = append(w.Files, TaskFile{Video: Video{name, 1 << 30, strings.Repeat("A", 40)}, Target: name, State: "未执行"})
				}
				j.Works = append(j.Works, w)
			}
			if err := s.update(j); err != nil {
				b.Fatal(err)
			}
			j.Works[0].Files[0].State = "核验中"
			b.ReportAllocs()
			for b.Loop() {
				if err := s.fileProgress(&j, &j.Works[0], 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type reviewPauseDrive struct {
	*fixtureDrive
	wrote, proceed chan struct{}
}

func (d *reviewPauseDrive) One(ctx context.Context, dest string, v Video, fetch pieceFetcher) error {
	e := d.fixtureDrive.One(ctx, dest, v, fetch)
	if d.calls == 1 {
		close(d.wrote)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.proceed:
		}
	}
	return e
}
func TestReviewPause(t *testing.T) {
	a, b := pairNodes(t)
	src := fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	b.hostCatalog = sdkCatalog{&testCatalog{match: "matched"}}
	b.cfg.prefs.IndexEpisodes = true
	if err := b.openCatalog(); err != nil {
		t.Fatal(err)
	}
	defer b.catalog.db.Close()
	if err := b.indexSnapshot(localSource, b.own); err != nil {
		t.Fatal(err)
	}
	dir := "/网盘/剧集"
	for _, ep := range []string{"S01E02", "S02E01"} {
		src.tree[dir] = append(src.tree[dir], fixtureEntry(Video{"剧." + ep + ".mkv", 23, file.SHA1}))
	}
	testShares(a, "bob", map[string]string{"tv/30": dir})
	pol := a.cfg.policy("bob")
	pol.Episodes = true
	a.cfg.prefs.Policies[policyID("bob", a.cfg.Peers["bob"])] = pol
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	v, e := b.transferPlan(t.Context(), "tv/30", "alice", false)
	if e != nil {
		t.Fatal(e)
	}
	d := &reviewPauseDrive{dst, make(chan struct{}), make(chan struct{})}
	b.receiver = d
	j := Job{Key: "one", State: "排队中", Created: time.Now(), Works: []Work{{ID: v.ID, Peer: v.Peer, Name: v.Name, Label: "待整理", Dir: v.Dirs["待整理"], QueueScope: v.binding}}}
	if err := b.enqueue(j); err != nil {
		t.Fatal(err)
	}
	pause := func(paused string) {
		r := httptest.NewRequest("POST", "/tasks/queue", strings.NewReader("paused="+paused))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		b.jobPage(httptest.NewRecorder(), r)
	}
	select {
	case <-d.wrote:
	case <-time.After(3 * time.Second):
		t.Fatal("not started")
	}
	pause("1")
	close(d.proceed)
	for i := range 1000 {
		b.tasks.mu.Lock()
		first := b.tasks.list["one"].Works[0].Files[0].State
		b.tasks.mu.Unlock()
		if first == "已核验" {
			break
		}
		if i == 999 {
			t.Fatal("first not verified")
		}
		time.Sleep(time.Millisecond)
	}
	b.mu.Lock()
	err := b.recordItems([]receipt{{itemEvent: itemEvent{library: "7", item: "123"}, title: "tv/30", series: "42", episode: 1002}})
	b.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	pause("0")
	b.workers.Wait()
	result := b.tasks.list["one"]
	w := result.Works[0]
	if d.calls != 2 || len(w.Files) != 2 || w.Files[0].State != "已核验" || w.Files[1].State != "已核验" || w.Problem != "" {
		t.Fatal("pause behavior changed", result)
	}
	t.Logf("batch=%s writes=%d S01E02=%s, S02E01=%s problem=%q", result.State, d.calls, w.Files[0].State, w.Files[1].State, w.Problem)
}

type reviewSlowCatalog struct{ nativeCatalog }

func (h reviewSlowCatalog) checkTitle(ctx context.Context, ids []string, id string, present bool) error {
	<-ctx.Done()
	return ctx.Err()
}
func TestReviewJobTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &Peer{Endpoint: Endpoint{URL: "https://peer.example/novamesh"}}
		n := &node{cfg: Config{Name: "home", hostID: "server", prefs: Profile{LibraryIDs: []string{"7"}, ServerID: "server"}, Peers: map[string]*Peer{"bob": p}, Destinations: map[string]string{"收件箱": "/dest"}}, own: Library{Updated: time.Now(), Titles: Book{"movie/1": {"movie/1", "本机", 2000}}}, peers: map[string]Library{"bob": {Updated: time.Now(), Titles: Book{"movie/2": {"movie/2", "好友", 2000}}, Offers: map[string]bool{"movie/2": true}}}, hostCatalog: reviewSlowCatalog{}, receiver: &fixtureDrive{}}
		start := time.Now()
		v, e := n.transferPlan(t.Context(), "movie/2", "bob", false)
		if e != nil {
			t.Fatal(e)
		}
		if err := n.enqueue(Job{Key: "one", State: "排队中", Created: start, Works: []Work{{ID: v.ID, Name: v.Name, Peer: v.Peer, Label: "收件箱", Dir: "/dest", QueueScope: v.binding}}}); err != nil {
			t.Fatal(err)
		}
		n.workers.Wait()
		if time.Since(start) != 30*time.Minute || !strings.Contains(n.tasks.list["one"].Message, "超时") {
			t.Fatal("timeout behavior changed", n.tasks.list["one"])
		}
		t.Logf("time=%v, status=%q, msg=%q", time.Since(start), n.tasks.list["one"].State, n.tasks.list["one"].Message)
	})
}
