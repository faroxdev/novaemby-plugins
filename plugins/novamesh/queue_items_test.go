package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestSplitAndRename(t *testing.T) {
	for in, want := range map[string]string{
		"test.mp4":                        "test {tmdb-123}.mp4",
		"test.2160p {tmdb-123}.mkv":       "test.2160p {tmdb-123}.mkv",
		"test [tmdbid-123].mkv":           "test [tmdbid-123].mkv",
		"test [tmdb-456].mp4":             "",
		strings.Repeat("a", 250) + ".mp4": "",
	} {
		if got := targetName("movie/123", in); got != want {
			t.Errorf("%q -> %q", in, got)
		}
	}
	v := Preview{ID: "tv/123"}
	for _, name := range []string{"s01e01.mkv", "s01e02.mkv", "S01E03-E04.mkv", "S03E03.mkv", "绝对集数 05.mkv"} {
		v.Files = append(v.Files, Video{name, 1, file.SHA1})
	}
	if err := v.classifyFiles([]int{1001}, []int{1001, 1002, 1003, 1004}, true); err != nil || len(v.Files) != 1 || len(v.Held) != 3 || v.Files[0].Name != "s01e02.mkv" {
		t.Fatal(v, err)
	}
}

type itemCatalog struct{ nativeCatalog }

func (itemCatalog) checkTitle(_ context.Context, _ []string, id string, _ bool) error {
	if id == "movie/11" {
		return errMatchConflict
	}
	return nil
}
func TestUncertainItemDoesNotBlock(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	testShares(a, "bob", map[string]string{"movie/11": "/网盘/电影/星港来信 (2025)", "movie/81": "/网盘/电影/蓝色钟楼 (2023)"})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	b.hostCatalog = itemCatalog{b.hostCatalog}
	j := Job{Key: "mixed", State: "排队中", Created: time.Now()}
	for _, id := range []string{"movie/11", "movie/81"} {
		v, err := b.transferPlan(t.Context(), id, "alice", false)
		if err != nil {
			t.Fatal(err)
		}
		j.Works = append(j.Works, Work{ID: id, Name: v.Name, Peer: v.Peer, Label: v.Default, Dir: v.Dirs[v.Default], QueueScope: v.binding})
	}
	if err := b.enqueue(j); err != nil {
		t.Fatal(err)
	}
	b.workers.Wait()
	got := b.tasks.list["mixed"]
	if dst.calls != 1 || got.Works[0].Status(got.State) != "待定" || got.Works[1].Status(got.State) != "待入库" || len(b.tasks.pending()) != 1 {
		t.Fatal(dst.calls, got)
	}
	for state, title := range map[string]string{"held": j.Works[0].Name, "waiting": j.Works[1].Name} {
		w := httptest.NewRecorder()
		b.jobPage(w, httptest.NewRequest("GET", "/tasks?state="+state, nil))
		if !strings.Contains(w.Body.String(), title) || strings.Count(w.Body.String(), `class="job"`) != 1 {
			t.Fatal(state)
		}
	}
}

func TestResumeOnlyUntouched(t *testing.T) {
	a, b := pairNodes(t)
	src := fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	dir := "/网盘/电影/星港来信 (2025)"
	src.tree[dir] = nil
	work := Work{Peer: "alice", Label: "待整理", Dir: "/网盘/收件箱", ID: "movie/11", Name: "星港来信", QueueScope: "previous-start"}
	for i, state := range []string{"已核验", "未确认", "未执行"} {
		v := Video{fmt.Sprint(i) + ".mkv", 1, file.SHA1}
		src.tree[dir] = append(src.tree[dir], fixtureEntry(v))
		work.Files = append(work.Files, TaskFile{Video: v, State: state})
	}
	testShares(a, "bob", map[string]string{"movie/11": dir, "movie/81": "/网盘/电影/蓝色钟楼 (2023)"})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	now := time.Now()
	second := Work{Peer: "alice", Label: work.Label, Dir: work.Dir, ID: "movie/81", Name: "蓝色钟楼", QueueScope: "previous-start"}
	for _, j := range []Job{
		{Key: "one", State: "待核对", Created: now, Works: []Work{work}},
		{Key: "two", State: "已停止", Created: now.Add(-time.Nanosecond), Works: []Work{second}},
		{Key: "outside", State: "已停止", Created: now.Add(-time.Second), Works: []Work{second}},
	} {
		if err := b.tasks.update(j); err != nil {
			t.Fatal(err)
		}
	}
	control := func(f url.Values) string {
		r := httptest.NewRequest("POST", "/tasks/queue", strings.NewReader(f.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		b.routes().ServeHTTP(w, r)
		return w.Body.String()
	}
	control(url.Values{"paused": {"1"}})
	html := control(url.Values{"resume": {"one"}, "revision": {fmt.Sprint(b.tasks.revision)}})
	if !strings.Contains(html, "已继续 2 部") || b.tasks.working || dst.calls > 0 || len(b.tasks.queue) != 2 {
		t.Fatal("pause or grouping", len(b.tasks.queue))
	}
	control(url.Values{"paused": {"0"}})
	b.workers.Wait()
	if dst.calls != 2 || b.tasks.list["outside"].State != "已停止" || b.tasks.list["one"].Works[0].Files[1].State != "未确认" || dst.tree[work.Dir][0].Name != "2 {tmdb-11}.mkv" {
		t.Fatal(dst.calls, b.tasks.list)
	}
}

type manifestTransport func(*http.Request) (*http.Response, error)

func (f manifestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestPacingAndBackoff(t *testing.T) {
	old := client
	defer func() { client = old }()
	synctest.Test(t, func(t *testing.T) {
		p := &Peer{Endpoint: Endpoint{URL: "https://example.test"}}
		n := &node{cfg: Config{Peers: map[string]*Peer{"bob": p}}, peers: map[string]Library{"bob": {Offers: map[string]bool{"movie/1": true}}}}
		codes := []int{503, 429, 200, 200, 403, 503, 503, 503, 200}
		var times []time.Time
		client = &http.Client{Transport: manifestTransport(func(r *http.Request) (*http.Response, error) {
			code := codes[len(times)]
			times = append(times, time.Now())
			b, _ := json.Marshal([]Video{file})
			return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(string(b))), Header: http.Header{}}, nil
		})}
		read := func() error { _, err := n.readManifest(t.Context(), "bob", p, "movie/1"); return err }
		if read() != nil || read() != nil || read() == nil || read() == nil || read() != nil || len(times) != 9 {
			t.Fatal(times)
		}
		for i, d := range []time.Duration{2, 4, 1, 1, 1, 2, 4, 8} {
			if times[i+1].Sub(times[i]) != d*time.Second {
				t.Fatal(times)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := n.readManifest(ctx, "bob", p, "movie/1"); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
