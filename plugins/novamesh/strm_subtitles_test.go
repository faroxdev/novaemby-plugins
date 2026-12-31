package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestPerPeerVerificationPolicy(t *testing.T) {
	var s taskStore
	if err := s.open(filepath.Join(t.TempDir(), "tasks.db")); err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	q := verifyRequest{ID: "movie/11", File: Video{"one.mkv", 1 << 30, file.SHA1}, Length: verifyPrefix, chain: true}
	prefix, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{})
	if !ok {
		t.Fatal("default prefix")
	}
	q.Ticket = prefix
	q.Offset = 4 << 20
	q.Length = verifyPiece
	if _, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{}); ok {
		t.Fatal("legacy exceeded 1 MiB")
	}
	if _, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{ExtendedVerification: true}); !ok {
		t.Fatal("opt in")
	}
	q.Offset, q.Length, q.Ticket = 0, verifyPrefix, ""
	if _, ok := s.reservePiece(t.Context(), "old", "new", q, Policy{}); ok {
		t.Fatal("downgrade erased prior charges")
	}
	if _, ok := s.reservePiece(t.Context(), "other", "rev", q, Policy{}); !ok {
		t.Fatal("other peer was charged")
	}
}

func TestStrictStreams(t *testing.T) {
	p := Profile{}
	formats, err := normalizeFormats(" .MKV, .mp4 .mkv FLV")
	if err != nil || formats != "mkv mp4 flv" {
		t.Fatal(formats, err)
	}
	for _, raw := range []string{"../mp4", "mkv strm", "sh", "", "*.srt"} {
		if _, err := normalizeFormats(raw); err == nil {
			t.Error(raw)
		}
	}
	for _, target := range []string{"https://example.test/disk/one.iso?ext=.mkv", "/two.rm", "/disc.iso?ext=.mkv", "/data#title.mp4", "/a.mkv\n/b.mkv", "/a/../b.mp4", "/a.flv", "/missing", "/a/.mkv"} {
		if streamPath(target, p.Videos()) != "" {
			t.Error(target)
		}
	}
	if streamPath("https://example.test/a.FLV?token=123", formats) != "/a.FLV" {
		t.Fatal("custom extension")
	}
	dir := t.TempDir()
	stage := &fileStage{profile: &p}
	l := Library{streams: streamIndex{}, Titles: Book{}, Episodes: map[string][]int{"tv/7": {1001, 1002}}}
	add := func(id, local, target string, ep int) {
		l.Titles[id] = Title{id, id, 2025}
		if target != "" {
			if err := os.WriteFile(filepath.Join(dir, local), []byte(target), 0600); err != nil {
				t.Fatal(err)
			}
		}
		x := catalogItem{LibraryID: "7", Path: filepath.Join(dir, local), Season: 1, Episode: ep}
		if ep != 0 {
			x.SeriesID = "show"
		}
		stage.indexStream(&l, id, x)
	}
	add("movie/1", "one.STRM", "https://example.test/disk/Login%3A%20OVERLORD.mkv?auth=123", 0)
	add("movie/2", "two.strm", "/disk/two.iso", 0)
	add("movie/3", "three.strm", "/disk/three.rm", 0)
	add("movie/4", "four.mkv", "/disk/four.mkv", 0)
	add("movie/5", "five.strm", "", 0)
	add("movie/6", "six.strm", "/disk/noextension", 0)
	add("tv/7", "ep1.strm", "/disk/show.S01E01.webm", 1)
	add("tv/7", "ep2.strm", "/disk/show.S01E02.iso", 2)
	add("tv/7", "ep3.strm", "/disk/show.S01E03.mkv", 3)
	v := l.streamView(p.Videos(), Policy{Episodes: true}, fileAccess{})
	if !v.STRM || len(v.Titles) != 2 || v.Titles["movie/1"].ID == "" || !slices.Equal(v.Episodes["tv/7"], []int{1001}) {
		t.Fatalf("%+v", v)
	}
	if len(l.streamView("mp4", Policy{}, fileAccess{}).Titles) != 0 {
		t.Fatal("receiver's extensions ignored")
	}
}
