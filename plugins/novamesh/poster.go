package main

import (
	"bytes"
	"context"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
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

// The catalog intentionally retains directories, not a second in-memory
// copy of every media filename. Ask the host for a specific movie only on
// a miss, checking the current library, provider ID and path before use.
func (n *node) catalogPoster(ctx context.Context, own Library, id string) []byte {
	dirs := own.paths[id]
	if b := localPoster(ctx, dirs); len(b) > 0 || ctx.Err() != nil {
		return b
	}
	itemID := own.itemIDs[id]
	if len(dirs) == 0 || !strings.HasPrefix(id, "movie/") || !hostObjectID.MatchString(itemID) {
		return nil
	}
	n.mu.RLock()
	catalog, ok := n.hostCatalog.(sdkCatalog)
	ids := n.cfg.prefs.LibraryIDs
	n.mu.RUnlock()
	if !ok {
		return nil
	}
	item, err := catalog.host.Item(ctx, itemID)
	if err != nil || item == nil || item.ID != itemID || item.Type != "Movie" || !slices.Contains(ids, item.LibraryID) {
		return nil
	}
	for provider, value := range item.ProviderIDs {
		if !strings.EqualFold(provider, "tmdb") || "movie/"+value != id {
			continue
		}
		file := strings.ReplaceAll(item.Path, "\\", "/")
		dir := path.Dir(file)
		if !slices.Contains(dirs, dir) || !browseDir(file) || dir == "/" || (!videoExt.MatchString(file) && !strings.EqualFold(path.Ext(file), ".strm")) {
			return nil
		}
		stem := strings.TrimSuffix(path.Base(file), path.Ext(file))
		if stem == "" {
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
		names := []string{stem + "-poster", stem + ".poster", stem + "_poster", stem}
		if b := exactPoster(ctx, root, names); len(b) != 0 {
			return b
		}
		return metadataPoster(ctx, root, names)
	}
	return nil
}

var artExtensions = []string{".jpg", ".jpeg", ".webp", ".png", ".gif"}

func namedPoster(ctx context.Context, root *os.Root, bases []string) []byte {
	for _, base := range bases {
		for _, ext := range artExtensions {
			if ctx.Err() != nil {
				return nil
			}
			if b := readPoster(root, base+ext); len(b) > 0 {
				return b
			}
		}
	}
	return nil
}

// Match only the listed stems, also on case-sensitive filesystems. Keep
// direct lookups for large directories and mounts without list permission.
func exactPoster(ctx context.Context, root *os.Root, bases []string) []byte {
	if b := namedPoster(ctx, root, bases); len(b) > 0 || ctx.Err() != nil {
		return b
	}
	f, err := root.Open(".")
	if err != nil {
		return nil
	}
	defer f.Close()
	entries, err := f.ReadDir(1024)
	if err != nil && err != io.EOF {
		return nil
	}
	for _, e := range entries {
		if ctx.Err() != nil {
			return nil
		}
		ext := path.Ext(e.Name())
		if !e.Type().IsRegular() || !slices.Contains(artExtensions, strings.ToLower(ext)) {
			continue
		}
		for _, base := range bases {
			if strings.EqualFold(strings.TrimSuffix(e.Name(), ext), base) {
				if b := readPoster(root, e.Name()); len(b) > 0 {
					return b
				}
			}
		}
	}
	return nil
}

func metadataPoster(ctx context.Context, root *os.Root, bases []string) []byte {
	st, err := root.Lstat("metadata")
	if err != nil || !st.IsDir() {
		return nil
	}
	sub, err := root.OpenRoot("metadata")
	if err != nil {
		return nil
	}
	defer sub.Close()
	return exactPoster(ctx, sub, bases)
}

func localPoster(ctx context.Context, dirs []string) []byte {
	dirs = slices.Clone(dirs)
	slices.SortStableFunc(dirs, func(a, b string) int { return len(a) - len(b) })
	if len(dirs) == 0 {
		return nil
	}
	select {
	case posterSlots <- struct{}{}:
	case <-ctx.Done():
		return nil
	}
	defer func() { <-posterSlots }()
	for _, dir := range dirs {
		if ctx.Err() != nil {
			break
		}
		if cleanDir(dir) {
			if b := posterInDir(ctx, dir); len(b) > 0 {
				return b
			}
		}
	}
	return nil
}
func posterInDir(ctx context.Context, dir string) []byte {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil
	}
	defer root.Close()
	bases := []string{"poster", "folder", "cover", "movie", path.Base(dir) + "-poster", "season-all-poster"}
	if b := namedPoster(ctx, root, bases[:2]); len(b) > 0 {
		return b
	}
	// Use a file-specific cover only when there is exactly one candidate.
	folder, err := root.Open(".")
	if err != nil {
		return nil
	}
	defer folder.Close()
	// Never infer a unique filename from a partial directory listing.
	entries, err := folder.ReadDir(1025)
	if (err != nil && err != io.EOF) || len(entries) > 1024 {
		return metadataPoster(ctx, root, bases)
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	names := map[string]string{}
	var specific, stem string
	var posters, media int
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		name := strings.ToLower(e.Name())
		ext := path.Ext(name)
		base := strings.TrimSuffix(name, ext)
		switch {
		case ext == ".strm" || videoExt.MatchString(name):
			stem = base
			media++
		case slices.Contains(artExtensions, ext):
			names[name] = e.Name()
			if strings.HasSuffix(base, "-poster") {
				specific = e.Name()
				posters++
			}
		}
	}
	candidates := append(bases, path.Base(dir))
	if media == 1 && stem != "" {
		candidates = append(candidates, stem+"-poster", stem+".poster", stem+"_poster", stem)
	}
	for _, base := range candidates {
		for _, ext := range artExtensions {
			if ctx.Err() != nil {
				return nil
			}
			if name := names[strings.ToLower(base)+ext]; name != "" {
				if b := readPoster(root, name); len(b) > 0 {
					return b
				}
			}
		}
	}
	if posters == 1 && media == 0 {
		if b := readPoster(root, specific); len(b) > 0 {
			return b
		}
	}
	return metadataPoster(ctx, root, bases)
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
	id, peers := r.URL.Query().Get("id"), r.URL.Query()["peer"]
	if !validID.MatchString(id) {
		http.NotFound(w, r)
		return
	}
	n.mu.RLock()
	own := n.own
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
		b = n.catalogPoster(ctx, own, id)
	}
	var status posterStatus
	for _, name := range peers[:min(3, len(peers))] {
		if len(b) != 0 || ctx.Err() != nil {
			break
		}
		n.mu.RLock()
		other, p := n.peers[name], n.cfg.Peers[name]
		allowed := n.cfg.catalogReady() && p != nil && p.URL != "" && other.Posters && other.Titles[id].ID == id
		n.mu.RUnlock()
		if !allowed {
			continue
		}
		var state posterStatus
		b, state = fetchPoster(ctx, p, id)
		n.mu.RLock()
		latest := n.peers[name]
		if p != n.cfg.Peers[name] || !latest.Posters || latest.Titles[id].ID != id {
			b = nil
		} else {
			status = max(status, state)
		}
		n.mu.RUnlock()
	}
	n.mu.RLock()
	valid := n.cfg.catalogReady() && own.Updated == n.own.Updated
	n.mu.RUnlock()
	if !valid {
		b = nil
	} else if len(b) == 0 && (status == posterBusy || ctx.Err() != nil) {
		http.Error(w, "poster temporarily unavailable", http.StatusServiceUnavailable)
		return
	} else if len(b) == 0 && status == posterNoFile {
		w.Header().Set("NovaMesh-Poster", "no-image")
	}
	sendPoster(w, r, b)
}

type posterStatus uint8

const (
	posterUnknown posterStatus = iota
	posterNoFile
	posterBusy
)

func fetchPoster(ctx context.Context, p *Peer, id string) ([]byte, posterStatus) {
	req, err := http.NewRequestWithContext(ctx, "GET", p.URL+"/v1/poster?id="+url.QueryEscape(id), nil)
	if err != nil {
		return nil, posterUnknown
	}
	setPeerToken(req, p.token)
	res, err := client.Do(req)
	if err != nil {
		return nil, posterBusy
	}
	defer res.Body.Close()
	if res.StatusCode == 429 || res.StatusCode >= 500 {
		return nil, posterBusy
	}
	if res.StatusCode == http.StatusNotFound && res.Header.Get("NovaMesh-Poster") == "no-image" {
		return nil, posterNoFile
	}
	typ, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != 200 || typ != "image/jpeg" {
		return nil, posterUnknown
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, maxThumbnail+1))
	if err != nil || len(b) > maxThumbnail {
		return nil, posterUnknown
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(b))
	if err != nil || cfg.Width > 360 || cfg.Height > 540 {
		return nil, posterUnknown
	}
	return b, posterUnknown
}
