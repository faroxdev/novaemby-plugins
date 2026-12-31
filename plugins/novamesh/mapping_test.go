package main

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type lookupFunc func(context.Context, string) ([]*pb.Entry, error)

func (f lookupFunc) List(ctx context.Context, dir string) ([]*pb.Entry, error) {
	return f(ctx, dir)
}

func TestOneSTRMSuggestion(t *testing.T) {
	base := t.TempDir()
	local := filepath.Join(base, "library/电影/测试片")
	if err := os.MkdirAll(local, 0700); err != nil {
		t.Fatal(err)
	}
	p := Profile{Roots: []string{"/library"}}
	l := Library{Titles: Book{"movie/1": {ID: "movie/1", Name: "测试片"}}, paths: map[string][]string{"movie/1": {local}}}
	want := Mapping{From: filepath.Join(base, "library"), To: "/library"}
	file := filepath.Join(local, "sample.STRM")
	for _, target := range []string{
		"\ufeff/cloud/clouddrive/mount/media/library/电影/测试片/片 名.ts\r\n",
		"https://user:private@example.invalid/d/library/电影/测试片/片%20名.ts?sign=private#secret",
	} {
		if err := os.WriteFile(file, []byte(target), 0600); err != nil {
			t.Fatal(err)
		}
		var calls atomic.Int32
		d := lookupFunc(func(_ context.Context, dir string) ([]*pb.Entry, error) {
			calls.Add(1)
			if dir != "/library/电影/测试片" {
				t.Errorf("unexpected CD2 directory %q", dir)
			}
			return []*pb.Entry{{FileType: 1, Name: "片 名.ts"}}, nil
		})
		row, err := infer(t.Context(), d, p, l)
		if err != nil || row.Mapping != want || !row.STRM || row.Saved || calls.Load() != 1 {
			t.Fatal(row, err, calls.Load())
		}
		n := &node{cfg: Config{prefs: p}, own: l, source: d}
		n.cfg.prefs.Rules = []Mapping{want}
		w := httptest.NewRecorder()
		n.infer(w, httptest.NewRequest("POST", "/infer", nil))
		body := w.Body.String()
		if !strings.Contains(body, "已保存") || strings.Contains(body, "data-from") || strings.Contains(body, "private") || strings.Contains(body, "secret") || strings.Contains(body, "片 名.ts") || calls.Load() != 2 {
			t.Fatal("saved rule, secret handling or lookup count incorrect")
		}
	}
	mismatch := lookupFunc(func(_ context.Context, _ string) ([]*pb.Entry, error) {
		return []*pb.Entry{{FileType: 1, Name: "other.mkv"}}, nil
	})
	if _, err := infer(t.Context(), mismatch, p, l); err == nil {
		t.Fatal("wrong video was accepted")
	}
	if err := os.WriteFile(file, []byte("/private/unchecked/片 名.ts"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := infer(t.Context(), nil, p, l); err == nil {
		t.Fatal("STRM outside saved roots must not trigger lookup")
	}
}

func TestSTRMRestrictions(t *testing.T) {
	for _, raw := range []string{"/library/../private/a.mkv", "https://example.org/library/%2E%2E/private/a.mp4", "relative.mkv", "/library/folder/a.mp4\n/other/a.mp4", "file:///library/film.mp4", "/library/meta.nfo", "https://example.org/library/film.strm"} {
		if videoPath(raw) != "" {
			t.Fatal("unexpected STRM content accepted")
		}
	}
	if driveDir("/disk/library/name/library/test/a.mp4", []string{"/library"}) != "" || driveDir("/disk/library2/movie/a.mp4", []string{"/library"}) != "" {
		t.Fatal("ambiguous or partial path match")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "movie.mkv"), []byte("/library/A/a.mp4"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("movie.mkv", filepath.Join(dir, "link.strm")); err != nil {
		t.Fatal(err)
	}
	if sampleSTRM(dir) != "" {
		t.Fatal("symlink read")
	}
}

func TestMappingWaitIsBounded(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	n := &node{cfg: Config{prefs: Profile{Roots: []string{"/library"}}}, own: Library{Titles: Book{"movie/1": {ID: "movie/1", Name: "样本"}}, paths: map[string][]string{"movie/1": {"/local/library/电影/样本"}}}}
	n.source = lookupFunc(func(_ context.Context, dir string) ([]*pb.Entry, error) {
		close(started)
		<-release
		return nil, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out := make(chan string, 1)
	go func() {
		w := httptest.NewRecorder()
		n.infer(w, httptest.NewRequestWithContext(ctx, "POST", "/infer", nil))
		out <- w.Body.String()
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("probe did not start")
	}
	cancel()
	select {
	case msg := <-out:
		if !strings.Contains(msg, "超时") {
			t.Fatal(msg)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked on a stalled reader")
	}
	w := httptest.NewRecorder()
	n.infer(w, httptest.NewRequest("POST", "/infer", nil))
	if !strings.Contains(w.Body.String(), "上一次查找") {
		t.Fatal("concurrent scan started")
	}
}
