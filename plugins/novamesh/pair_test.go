package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

func pairNodes(t *testing.T) (*node, *node) {
	t.Helper()
	setup := func(name string) (*node, *httptest.Server) {
		dir := t.TempDir()
		cfg := Config{Name: name, hostID: "server", dataDir: filepath.Join(dir, "data"), prefs: Profile{Alias: name, ServerID: "server", LibraryIDs: []string{"7"}}}
		if err := cfg.loadPairs(filepath.Join(dir, "node.json")); err != nil {
			t.Fatal(err)
		}
		n := &node{cfg: cfg, status: map[string]string{}, peers: map[string]Library{}, own: Library{Updated: time.Now(), Titles: Book{"movie/1": {"movie/1", "测试电影", 2025}}}, hostCatalog: sdkCatalog{&testCatalog{match: "unmatched"}}}
		app := &meshApp{n: n, handler: n.routes()}
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			out := app.serve(nil, &sdk.Request{Context: r.Context(), Path: r.URL.Path, Method: r.Method, Query: r.URL.Query(), Header: r.Header, Body: body})
			for k, v := range out.Header {
				w.Header()[k] = v
			}
			w.WriteHeader(out.Status)
			w.Write(out.Body)
		}))
		n.cfg.PublicURL = s.URL + meshPath
		n.cfg.prefs.PublicURL = n.cfg.PublicURL
		t.Cleanup(s.Close)
		return n, s
	}
	a, s := setup("alice")
	b, _ := setup("bob")
	old := client
	t.Cleanup(func() { client = old })
	client = s.Client()
	return a, b
}
func action(t *testing.T, n *node, path string, args url.Values) string {
	t.Helper()
	if args == nil {
		args = url.Values{}
	}
	if h := n.pairing.active; h != nil {
		args.Set("id", h.ID)
	}
	r := httptest.NewRequest("POST", "/friends/"+path, strings.NewReader(args.Encode()))

	r.Header.Set("HX-Request", "true")
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	n.routes().ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "</section>") {
		t.Fatal(w.Code, w.Body.String())
	}
	return w.Body.String()
}
func TestPair(t *testing.T) {
	a, b := pairNodes(t)
	html := action(t, a, "create", nil)
	code := a.cfg.PublicURL + "#alice." + a.pairing.active.Invite
	if !strings.Contains(html, code) {
		t.Fatal(html)
	}
	invite := a.pairing.active.Invite
	action(t, b, "preview", url.Values{"code": {code}})
	html = action(t, b, "join", nil)
	if a.pairing.active.Stage != "review" || !strings.Contains(html, a.pairing.active.Check()) || len(a.cfg.Peers)+len(b.cfg.Peers) != 0 {
		t.Fatal(html)
	}
	if _, e := b.send(t.Context(), a.cfg.PublicURL, "request", invite, key()); e == nil {
		t.Fatal("reused invitation")
	}
	if _, e := a.send(t.Context(), b.cfg.PublicURL, "accept", key(), key()); e == nil {
		t.Fatal("forged approval")
	}
	html = action(t, a, "approve", nil)
	if !strings.Contains(html, "配对成功") {
		t.Fatal(html)
	}
	p := a.cfg.Peers["bob"]
	q := b.cfg.Peers["alice"]
	if p.token != q.grant || p.grant != q.token || p.grant == p.token || strings.Contains(html, p.grant) {
		t.Fatal("credential mismatch")
	}
	for _, n := range []*node{a, b} {
		c := Config{Name: n.cfg.Name, PublicURL: n.cfg.PublicURL}
		if e := c.loadPairs(filepath.Join(filepath.Dir(filepath.Dir(n.cfg.pairFile)), "config.json")); e != nil || len(c.Peers) != 1 {
			t.Fatal("restore", e)
		}
		if f, e := os.Stat(c.pairFile); e != nil || f.Mode().Perm()&0077 != 0 {
			t.Fatal("file mode")
		}
	}
	var l Library
	if e := remote(t.Context(), q, "/v1/catalog", &l); e != nil || len(l.Offers) > 0 {
		t.Fatal(e)
	}
	if remote(t.Context(), q, "/v1/manifest?id=movie/1", &l) == nil {
		t.Fatal("manifest shared")
	}
	action(t, a, "remove", url.Values{"name": {"bob"}, "url": {p.URL}})
	if remote(t.Context(), q, "/v1/catalog", &l) == nil {
		t.Fatal("revocation failed")
	}
}
func TestExpiredAndInvalidPairs(t *testing.T) {
	a, b := pairNodes(t)
	for _, u := range []string{"http://localhost", "https://user@host", "https://host/path", "https://host?key", "https://host#x"} {
		if validOrigin(u) {
			t.Fatal(u)
		}
	}
	action(t, a, "create", nil)
	h := a.pairing.active
	h.Until = time.Now().Add(-time.Minute)
	if _, e := b.send(t.Context(), a.cfg.PublicURL, "request", h.Invite, key()); e == nil {
		t.Fatal("expired")
	}
	if reply := (&meshApp{n: a, handler: a.routes()}).serve(nil, &sdk.Request{Context: t.Context(), Method: "GET", Path: meshPath + "/friends"}); reply.Status != 401 {
		t.Fatal("admin required")
	}
}
