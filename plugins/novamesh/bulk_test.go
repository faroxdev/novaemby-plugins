package main

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCrossPageQueue(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	l := Library{Titles: Book{}, Offers: map[string]bool{}, Quality: map[string]string{}, Updated: time.Now()}
	for i := 1; i <= selectionLimit+10; i++ {
		id := fmt.Sprintf("movie/%04d", 1000+i)
		l.Titles[id] = Title{id, fmt.Sprintf("影片 %d", i), 2025}
		l.Offers[id] = i != 1
		l.Quality[id] = "4K"
	}
	l.Quality["movie/1002"] = "720p"
	b.peers["alice"] = l
	s := &b.tasks
	s.working = true
	if err := s.open(filepath.Join(t.TempDir(), "queue.db")); err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	if err := s.update(Job{Key: "old", State: "待入库", Works: []Work{{ID: "movie/1003"}}}); err != nil {
		t.Fatal(err)
	}
	get := func(query string) []boardPick {
		r := httptest.NewRequest("GET", "/rows?select=1&"+query, nil)
		w := httptest.NewRecorder()
		b.routes().ServeHTTP(w, r)
		var picks []boardPick
		if err := json.Unmarshal(w.Body.Bytes(), &picks); err != nil {
			t.Fatal(err, w.Code)
		}
		return picks
	}
	if got := get("view=give"); len(got) != 0 {
		t.Fatal("cannot select from give view")
	}
	if got := get("q=1002&quality=720p"); len(got) != 1 || got[0].ID != "movie/1002" {
		t.Fatal(got)
	}
	picks := get("quality=4K&page=2")
	if len(picks) != selectionLimit || picks[0].ID != "movie/1004" || picks[0].Peer != "alice" {
		t.Fatalf("invalid picks: %d", len(picks))
	}
	f := url.Values{}
	for _, x := range picks {
		f.Add("choice", x.Peer+":"+x.ID)
		f.Add("quality", "4K")
	}
	post := func() string {
		r := httptest.NewRequest("POST", "/queue", strings.NewReader(f.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		b.transfer(w, r)
		return w.Body.String()
	}
	f.Add("choice", "alice:movie/1505")
	f.Add("quality", "4K")
	if strings.Contains(post(), "data-queued") || len(s.queue) != 0 {
		t.Fatal("accepted oversized selection")
	}
	f["choice"] = f["choice"][:selectionLimit]
	f["quality"] = f["quality"][:selectionLimit]
	// A late conflict or database error must leave earlier chunks unqueued.
	last := f["choice"][selectionLimit-1]
	f["choice"][selectionLimit-1] = "alice:movie/1003"
	if strings.Contains(post(), "data-queued") || len(s.queue) != 0 || len(s.list) != 1 {
		t.Fatal("partial enqueue after conflict")
	}
	f["choice"][selectionLimit-1] = last
	if _, err := s.db.Exec("CREATE TRIGGER fail_late BEFORE INSERT ON tasks WHEN (SELECT count(*) FROM tasks)>2 BEGIN SELECT RAISE(ABORT,'test'); END"); err != nil {
		t.Fatal(err)
	}
	var count int
	if strings.Contains(post(), "data-queued") || s.db.QueryRow("SELECT COUNT(*) FROM tasks").Scan(&count) != nil || count != 1 || len(s.queue) != 0 || len(s.list) != 1 {
		t.Fatal("failed submission leaked jobs")
	}
	if _, err := s.db.Exec("DROP TRIGGER fail_late"); err != nil {
		t.Fatal(err)
	}
	if got := post(); !strings.Contains(got, "17 批") || len(s.queue) != 17 || len(s.pending()) != 501 {
		t.Fatal(got, len(s.queue))
	}
	pos := 0
	for _, job := range s.queue {
		if len(job.Works) > batchLimit || !job.Preparing() || s.list[job.Key].State != "排队中" {
			t.Fatal("unbounded job")
		}
		for _, w := range job.Works {
			if w.ID != picks[pos].ID || w.Quality != "4K" || len(w.Files) > 0 {
				t.Fatal("selection changed", pos)
			}
			pos++
		}
	}
	if pos != selectionLimit || len(get("quality=4K")) != 7 {
		t.Fatal("queued items still selectable")
	}
}

func TestExplicitResolution(t *testing.T) {
	for name, want := range map[string]string{"720.2026.WEB-DL.2160p.mkv": "4K", "1080.2025.720p.mp4": "720p", "电影.1080.mp4": "1080p"} {
		if got := quality(name); got != want {
			t.Fatal(name, got)
		}
	}
}
