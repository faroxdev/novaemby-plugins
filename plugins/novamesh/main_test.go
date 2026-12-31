package main

import (
	"context"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"testing"
	"time"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type fakeDrive struct{ saved string }

func (d *fakeDrive) List(_ context.Context, dir string) ([]*pb.Entry, error) {
	if dir != "/cloud/source" && d.saved == "" {
		return nil, nil
	}
	name := file.Name
	if d.saved != "" {
		name = path.Base(d.saved)
	}
	return []*pb.Entry{{FileType: 1, Name: name, Size: file.Size, Hashes: map[uint32]string{2: file.SHA1}}}, nil
}
func (d *fakeDrive) One(_ context.Context, dest string, _ Video, _ pieceFetcher) error {
	d.saved = dest
	return nil
}
func TestPeers(t *testing.T) {
	a, n := pairNodes(t)
	a.source = &fakeDrive{}
	a.cfg.Peers = map[string]*Peer{"b": {grant: key()}, "c": {grant: key()}}
	testShares(a, "b", map[string]string{"movie/1": "/cloud/source"})
	p := &Peer{Endpoint: Endpoint{URL: a.cfg.PublicURL, token: a.cfg.Peers["b"].grant}}
	var b Library
	if e := remote(t.Context(), p, "/v1/catalog", &b); e != nil || !b.Offers["movie/1"] || len(b.Titles) != 1 {
		t.Fatal(b, e)
	}
	for _, key := range []string{"", "wrong", a.cfg.Peers["c"].grant} {
		other := *p
		other.token = key
		var v []Video
		if remote(t.Context(), &other, "/v1/manifest?id=movie/1", &v) == nil {
			t.Fatal("leaked manifest")
		}
	}
	d := &fakeDrive{}
	n.cfg.Peers = map[string]*Peer{"a": p}
	n.cfg.Destinations = map[string]string{"films": "/local/in"}
	n.own.Titles = Book{"tv/1": {"tv/1", "剧", 2001}}
	n.peers = map[string]Library{"a": b}
	n.receiver = d
	h := n.routes()
	post := func(route string, v url.Values) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", route, strings.NewReader(v.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("HX-Request", "true")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	v := url.Values{"id": {"movie/1"}, "peer": {"a"}}
	html := post("/preview", v).Body.String()
	_, tail, ok := strings.Cut(html, `name="digest" value="`)
	if !ok || !strings.Contains(html, "test {tmdb-1}.mp4") || !strings.Contains(html, "/local/in") {
		t.Fatal(html)
	}
	digest, _, _ := strings.Cut(tail, `"`)
	v.Set("file_0_0", "on")
	v.Set("target", "films")
	v.Set("digest", "stale")
	post("/receive", v)
	v.Set("target", "/arbitrary")
	v.Set("digest", digest)
	post("/receive", v)
	if d.saved != "" {
		t.Fatal("unapproved receive")
	}
	v.Set("file_0_0", "on")
	v.Set("target", "films")
	w := post("/receive", v)
	for until := time.Now().Add(3 * time.Second); ; {
		n.tasks.mu.Lock()
		busy := n.tasks.working
		n.tasks.mu.Unlock()
		if !busy {
			break
		}
		if time.Now().After(until) {
			t.Fatal("worker timeout")
		}
		time.Sleep(time.Millisecond)
	}
	if d.saved != "/local/in/test {tmdb-1}.mp4" {
		t.Fatal(w.Body.String())
	}
}

func TestTitlesOnlyReceipt(t *testing.T) {
	var s taskStore
	j := Job{Key: "mixed", State: "待入库", Works: []Work{{ID: "tv/1", Files: []TaskFile{{Video: Video{Name: "S01E03.mkv"}, State: "已核验"}}}, {ID: "movie/2"}}}
	if err := s.update(j); err != nil {
		t.Fatal(err)
	}
	l := Library{Titles: Book{"tv/1": {ID: "tv/1"}, "movie/2": {ID: "movie/2"}}, Updated: time.Now()}
	s.reconcileScan(l, true)
	if s.list["mixed"].State != "待入库" {
		t.Fatal("incomplete episode scan")
	}
	s.reconcileScan(l, false)
	if s.list["mixed"].State != "已识别作品" || len(s.pending()) != 0 {
		t.Fatal("titles-only receipt blocked", s.list)
	}
}
