package main

import (
	"bytes"
	"image"
	"image/jpeg"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestQueuedTransfer(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	dst := fixtureNode(t, b, a)
	testShares(a, "bob", map[string]string{"movie/11": "/网盘/电影/星港来信 (2025)", "movie/81": "/网盘/电影/蓝色钟楼 (2023)"})
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	b.tasks.working = true
	post := func(f url.Values) string {
		r := httptest.NewRequest("POST", "/queue", strings.NewReader(f.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		b.transfer(w, r)
		return w.Body.String()
	}
	f := url.Values{"choice": {"alice:movie/11", "alice:movie/81"}, "quality": {"1080p", "4K"}}
	f.Set("target", "missing")
	post(f)
	f.Del("target")
	post(url.Values{"choice": {"alice:movie/11", "alice:movie/11"}, "quality": {"", ""}})
	post(url.Values{"choice": {"alice:movie/11"}, "quality": {"invalid"}})
	if len(b.tasks.queue) != 0 {
		t.Fatal("invalid queue accepted")
	}
	c := client
	client = nil // A direct submission must never need the peer connection.
	html := post(f)
	client = c
	if len(b.tasks.queue) != 1 || !strings.Contains(html, "data-queued") || strings.Contains(html, "id=\"review\"") {
		t.Fatal(html)
	}
	j := b.tasks.queue[0]
	if !j.Preparing() || len(j.Works) != 2 || len(j.Works[0].Files) != 0 || strings.Contains(post(f), "data-queued") {
		t.Fatal("not deferred or duplicate accepted")
	}
	j.Works[1].Quality = "720p"
	if err := b.execute(t.Context(), &j); err == nil || dst.calls != 0 || j.Works[1].Problem == "" {
		t.Fatal("quality mismatch not stopped")
	}
	j = b.tasks.list[j.Key]
	j.Works = slices.Clone(j.Works)
	j.Works[1].Quality = "4K"
	j.Works[1].Problem = ""
	if err := b.execute(t.Context(), &j); err != nil || dst.calls != 2 || j.Progress() != "2 / 2" {
		t.Fatal(err, j.Progress())
	}
}

func TestTaskDetailsAndDelete(t *testing.T) {
	n := &node{}
	db := filepath.Join(t.TempDir(), "tasks.db")
	s := &n.tasks
	if err := s.open(db); err != nil {
		t.Fatal(err)
	}
	j := Job{Key: "sample", State: "待入库", Works: []Work{{ID: "movie/1", Files: []TaskFile{{State: "已核验"}}}, {ID: "tv/2", Files: []TaskFile{{Video: Video{Name: "S01E01.mkv"}, State: "已核验"}, {Video: Video{Name: "S01E02.mkv"}, State: "已核验"}}}}}
	if err := s.update(j); err != nil {
		t.Fatal(err)
	}
	old := s.list[j.Key]
	s.reconcileArrivals(Library{}, true, map[string][]int{"movie/1": nil, "tv/2": {1001}})
	got := s.list[j.Key]
	if got.State != "待入库" || got.Works[0].Receipt != "已入库" || got.Works[1].Files[0].Receipt != "已入库" || got.Works[1].Files[1].Receipt != "" || old.Works[1].Files[0].Receipt != "" || len(s.pending()) != 1 {
		t.Fatal(got)
	}
	s.reconcileArrivals(Library{}, true, map[string][]int{"tv/2": {1002}})
	if s.list[j.Key].State != "已入库" {
		t.Fatal("missing receipt")
	}
	if err := s.update(Job{Key: "active", State: "执行中"}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"active", "sample"} {
		r := httptest.NewRequest("POST", "/tasks/delete", strings.NewReader("key="+key))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		n.jobPage(httptest.NewRecorder(), r)
	}
	if len(s.list) != 1 || !s.list["active"].Active() {
		t.Fatal(s.list)
	}
	s.db.Close()
	var restored taskStore
	if err := restored.open(db); err != nil {
		t.Fatal(err)
	}
	defer restored.db.Close()
	if len(restored.list) != 1 || restored.list["active"].Key == "" {
		t.Fatal(restored.list)
	}
}

func TestPosterFallback(t *testing.T) {
	dir := t.TempDir()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 10, 15)), nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Poster.JPEG", "Film-Poster.JPG", "Cover.JPG", "Film.jpg"} {
		file := filepath.Join(dir, name)
		if err := os.WriteFile(filepath.Join(dir, "Film.strm"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, buf.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		if len(localPoster(t.Context(), []string{"/not/present", dir})) == 0 {
			t.Fatal(name)
		}
		os.Remove(file)
	}
	for _, name := range []string{"a-poster.jpg", "b-poster.jpg", "backdrop.jpg"} {
		if err := os.WriteFile(filepath.Join(dir, name), buf.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if len(localPoster(t.Context(), []string{dir})) > 0 {
		t.Fatal("ambiguous poster")
	}
}

func TestInterruptedEpisodeReceipts(t *testing.T) {
	var s taskStore
	j := Job{Key: "partial", State: "待核对", Works: []Work{{ID: "tv/1", Files: []TaskFile{
		{Video: Video{Name: "S01E01.mkv"}, State: "已核验"},
		{Video: Video{Name: "S01E02.mkv"}, State: "未确认"},
	}}}}
	if err := s.update(j); err != nil {
		t.Fatal(err)
	}
	s.reconcileArrivals(Library{}, true, map[string][]int{"tv/1": {1001, 1002}})
	got := s.list[j.Key]
	w := got.Works[0]
	if !got.CanRetry() || w.Status(got.State) != "待核对" || w.Files[0].Receipt != "已入库" || w.Files[1].Receipt != "" {
		t.Fatal(got)
	}
}
