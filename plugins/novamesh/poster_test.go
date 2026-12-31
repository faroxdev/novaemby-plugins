package main

import (
	"bytes"
	"context"
	"image"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

type artworkCatalog struct {
	*testCatalog
	movie *sdk.Item
}

func (h artworkCatalog) Item(_ context.Context, id string) (*sdk.Item, error) {
	if h.movie.ID != id {
		return nil, errNativeScope
	}
	return h.movie, nil
}

func TestMoviePosterUsesSelectedHostItem(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	const id, stem = "movie/1234567", "星港来信 (2025)"
	dir := t.TempDir()
	b.own.Titles[id] = Title{id, "星港来信", 2025}
	b.own.itemIDs = map[string]string{id: "private"}
	b.own.paths = map[string][]string{id: {dir}}
	movie := &sdk.Item{Type: "Movie", ID: "private", LibraryID: "7", ProviderIDs: map[string]string{"Tmdb": "1234567"}, Path: filepath.Join(dir, stem+".strm")}
	b.hostCatalog = sdkCatalog{artworkCatalog{&testCatalog{}, movie}}
	write := func(name string, width int) {
		t.Helper()
		var data bytes.Buffer
		if width > 0 {
			if err := jpeg.Encode(&data, image.NewRGBA(image.Rect(0, 0, width, 40)), nil); err != nil {
				t.Fatal(err)
			}
			data.WriteString("private metadata")
		}
		if err := os.WriteFile(filepath.Join(dir, name), data.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(stem+".strm", 0)
	write("other.mkv", 0)
	write("other-poster.jpg", 25)
	if err := b.cfg.setPolicy("alice", Policy{Posters: true}); err != nil {
		t.Fatal(err)
	}
	a.fetchPeer(t.Context(), "bob", a.cfg.Peers["bob"])
	check := func(status int, missing bool) {
		t.Helper()
		w := httptest.NewRecorder()
		a.poster(w, httptest.NewRequest("GET", "/poster?id="+id+"&peer=bob", nil))
		if w.Code != status || (w.Header().Get("NovaMesh-Poster") == "no-image") != missing || bytes.Contains(w.Body.Bytes(), []byte("private")) {
			t.Fatal(w.Code, status)
		}
		if status == 200 {
			cfg, err := jpeg.DecodeConfig(w.Body)
			if err != nil || cfg.Width != 30 {
				t.Fatal(cfg, err)
			}
		}
	}
	check(404, true)
	name := stem + "-Poster.JPG"
	write(name, 30)
	check(200, false)
	movie.LibraryID = "outside"
	check(404, true)
	movie.LibraryID = "7"
	movie.ProviderIDs["Tmdb"] = "123"
	check(404, true)
	movie.ProviderIDs["Tmdb"] = "1234567"
	if err := os.Mkdir(filepath.Join(dir, "metadata"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, name), filepath.Join(dir, "metadata", stem+".poster.jpg")); err != nil {
		t.Fatal(err)
	}
	check(200, false)
	if err := b.cfg.setPolicy("alice", Policy{}); err != nil {
		t.Fatal(err)
	}
	check(404, false)
}

func TestPosterTemporaryFailure(t *testing.T) {
	a, b := pairNodes(t)
	fixtureNode(t, a, b)
	fixtureNode(t, b, a)
	b.own.Posters = true
	a.peers["bob"] = b.own
	for _, test := range []struct{ upstream, want int }{{503, 503}, {429, 503}, {403, 404}, {404, 404}} {
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(test.upstream) }))
		client = s.Client()
		a.cfg.Peers["bob"].URL = s.URL
		w := httptest.NewRecorder()
		a.poster(w, httptest.NewRequest("GET", "/poster?id=movie/22&peer=bob", nil))
		s.Close()
		if w.Code != test.want {
			t.Error(test.upstream, w.Code, test.want)
		}
	}
}
