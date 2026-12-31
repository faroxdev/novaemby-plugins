package main

import (
	"bytes"
	"context"
	"image"
	"image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

// Limit concurrent decoding, including slow reads on mounted filesystems.
// A peer supplies only a catalog ID, never a path, URL or filename.
// A single 16-bit PNG can take 48 MB of decoded pixels during a scan.
var posterSlots = make(chan struct{}, 1)

const maxPoster = 6 << 20
const maxThumbnail = 256 << 10

func localPoster(ctx context.Context, dirs []string) []byte {
	dir := ""
	for _, d := range dirs {
		if cleanDir(d) && (dir == "" || len(d) < len(dir)) {
			dir = d
		}
	}
	if dir == "" {
		return nil
	}
	select {
	case posterSlots <- struct{}{}:
	case <-ctx.Done():
		return nil
	}
	defer func() { <-posterSlots }()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil
	}
	defer root.Close()
	for _, name := range []string{"poster.jpg", "poster.webp", "poster.png", "folder.jpg"} {
		if b := readPoster(root, name); len(b) > 0 {
			return b
		}
	}
	// Use a file-specific cover only when there is exactly one candidate.
	folder, err := root.Open(".")
	if err != nil {
		return nil
	}
	defer folder.Close()
	entries, err := folder.ReadDir(64)
	if (err != nil && err != io.EOF) || len(entries) >= 64 {
		return nil
	}
	var name string
	for _, entry := range entries {
		if strings.HasSuffix(strings.ToLower(entry.Name()), "-poster.jpg") {
			if name != "" {
				return nil
			}
			name = entry.Name()
		}
	}
	if name == "" {
		return nil
	}
	return readPoster(root, name)
}

func readPoster(root *os.Root, name string) []byte {
	st, err := root.Lstat(name)
	if err != nil || !st.Mode().IsRegular() || st.Size() > maxPoster {
		return nil
	}
	f, err := root.Open(name)
	if err != nil {
		return nil
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil || !os.SameFile(st, opened) {
		return nil
	}
	b := make([]byte, st.Size())
	if _, err := io.ReadFull(f, b); err != nil {
		return nil
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(b))
	if err != nil || cfg.Height < 1 || cfg.Height > 5000 || cfg.Width < 1 || cfg.Width > 5000 || cfg.Width*cfg.Height > 6000000 {
		return nil
	}
	src, _, err := image.Decode(bytes.NewReader(b))
	if err != nil {
		return nil
	}
	// Re-encode only the scaled pixels. Filenames and embedded metadata stay local.
	scale := min(1., 360./float64(cfg.Width), 540./float64(cfg.Height))
	dst := image.NewRGBA(image.Rect(0, 0, max(1, int(float64(cfg.Width)*scale)), max(1, int(float64(cfg.Height)*scale))))
	draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, src.Bounds(), draw.Src, nil)
	var buf bytes.Buffer
	if jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 84}) != nil || buf.Len() > maxThumbnail {
		return nil
	}
	return buf.Bytes()
}

func sendPoster(w http.ResponseWriter, r *http.Request, b []byte) {
	if len(b) == 0 {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "image/jpeg")
	w.Write(b)
}

// Only the admin-facing handler can contact a peer. The peer endpoint
// always reads the sender's own selected catalog and never forwards requests.
func (n *node) poster(w http.ResponseWriter, r *http.Request) {
	id, name := r.URL.Query().Get("id"), r.URL.Query().Get("peer")
	if !validID.MatchString(id) {
		http.NotFound(w, r)
		return
	}
	n.mu.RLock()
	own, other, p := n.own, n.peers[name], n.cfg.Peers[name]
	ready := n.cfg.catalogReady()
	n.mu.RUnlock()
	if !ready {
		http.NotFound(w, r)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	var b []byte
	if own.Titles[id].ID == id {
		b = localPoster(ctx, own.paths[id])
	}
	if len(b) == 0 && p != nil && p.URL != "" && other.Posters && other.Titles[id].ID == id {
		b = fetchPoster(ctx, p, id)
	}
	n.mu.RLock()
	valid := n.cfg.catalogReady() && own.Updated == n.own.Updated && p == n.cfg.Peers[name]
	n.mu.RUnlock()
	if !valid {
		b = nil
	}
	sendPoster(w, r, b)
}

func fetchPoster(ctx context.Context, p *Peer, id string) []byte {
	req, err := http.NewRequestWithContext(ctx, "GET", p.URL+"/v1/poster?id="+url.QueryEscape(id), nil)
	if err != nil {
		return nil
	}
	setPeerToken(req, p.token)
	res, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "image/jpeg" {
		return nil
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, maxThumbnail+1))
	if err != nil || len(b) > maxThumbnail {
		return nil
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(b))
	if err != nil || cfg.Width > 360 || cfg.Height > 540 {
		return nil
	}
	return b
}
