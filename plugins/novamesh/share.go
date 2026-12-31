package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var qualityRE = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(2160p|4k|uhd|1080[pi]|720p)(?:[^a-z0-9]|$)`)
var bareQualityRE = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(2160|1080|720)(?:[^a-z0-9]|$)`)

func quality(name string) string {
	m := qualityRE.FindStringSubmatch(name)
	if m == nil {
		m = bareQualityRE.FindStringSubmatch(name)
	}
	if m == nil {
		return "未知"
	}
	switch strings.ToLower(m[1]) {
	case "2160", "2160p", "4k", "uhd":
		return "4K"
	case "1080", "1080i", "1080p":
		return "1080p"
	default:
		return "720p"
	}
}
func qualities(files []Video) string {
	var q []string
	for _, f := range files {
		if x := quality(f.Name); !slices.Contains(q, x) {
			q = append(q, x)
		}
	}
	slices.Sort(q)
	return strings.Join(q, " / ")
}
func ordered(files []Video) {
	slices.SortFunc(files, func(a, b Video) int { return strings.Compare(a.Name, b.Name) })
}
func stale(l Library) bool {
	return l.Updated.IsZero() || time.Since(l.Updated) > 24*time.Hour || time.Until(l.Updated) > 5*time.Minute
}
func (n *node) public(w http.ResponseWriter, r *http.Request) {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	n.mu.RLock()
	var peer *Peer
	name := ""
	if ok {
		for k, p := range n.cfg.Peers {
			if secureEqual(p.grant, bearer) {
				name = k
				peer = p
				break
			}
		}
	}
	own, d := n.own, n.source
	pol := n.cfg.policy(name)
	access := n.cfg.access(pol)
	selected := n.cfg.prefs.LibraryIDs
	version := n.receiverVersion
	indexing := n.refreshCancel != nil && n.progress.Stage != "同步好友" && len(access.libraries) > 0
	bad := n.status[n.cfg.Name] != ""
	configured := n.cfg.catalogReady()
	n.mu.RUnlock()
	if peer == nil {
		http.Error(w, "unauthorized", 401)
		return
	}
	if len(own.Titles) == 0 || bad || stale(own) || !configured {
		if configured {
			w.Header().Set("NovaMesh-Catalog", "unavailable")
		} else {
			w.Header().Set("NovaMesh-Catalog", "unconfigured")
		}
		http.Error(w, "unavailable", 503)
		return
	}
	if pol.Restricted && len(pol.CatalogLibraries) == 0 {
		w.Header().Set("NovaMesh-Catalog", "restricted")
		http.Error(w, "unavailable", 503)
		return
	}
	if r.URL.Path == "/v1/poster" {
		id := r.URL.Query().Get("id")
		if !pol.Posters || !validID.MatchString(id) || own.Titles[id].ID != id {
			http.NotFound(w, r)
			return
		}
		own = pol.project(own, selected, id)
		if own.Titles[id].ID != id {
			http.NotFound(w, r)
			return
		}
		b := n.catalogPoster(r.Context(), own, id)
		n.mu.RLock()
		valid := peer == n.cfg.Peers[name] && n.cfg.policy(name).Posters && n.cfg.policy(name).Revision == pol.Revision && n.cfg.catalogReady() && n.own.Updated == own.Updated
		n.mu.RUnlock()
		if !valid {
			b = nil
		} else if len(b) == 0 {
			// Only an authorized request for a known title can report this.
			w.Header().Set("NovaMesh-Poster", "no-image")
		}
		sendPoster(w, r, b)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/v1/catalog" {
		own = pol.project(own, selected, "")
		if len(own.Titles) == 0 {
			w.Header().Set("NovaMesh-Catalog", "restricted")
			http.Error(w, "unavailable", 503)
			return
		}
		if r.URL.Query().Has("strm") {
			formats, err := normalizeFormats(r.URL.Query().Get("strm"))
			if err != nil {
				http.Error(w, "invalid", 400)
				return
			}
			if own.streams == nil && !own.Updating {
				w.Header().Set("NovaMesh-Catalog", "unavailable")
				http.Error(w, "unavailable", 503)
				return
			}
			own = own.streamView(formats, pol, access)
		}
		if own.titleVersion == "" {
			own.versionCatalog()
		}
		episodes := ""
		if pol.Episodes {
			episodes = own.episodeVersion
		}
		// New grants can start a long file pass over a previously complete
		// catalog. Invalidate old ETags on both edges of that pass.
		own.Updating = own.Updating || indexing
		own.Posters = pol.Posters
		if !own.STRM || d == nil {
			own.Offers = map[string]bool{}
		}
		own.Quality = map[string]string{}
		if !own.STRM && d != nil && len(access.libraries) > 0 {
			for id, dirs := range own.fileDirs {
				if own.Titles[id].ID == id && access.offers(dirs) {
					own.Offers[id] = true
				}
			}
		}
		for id, s := range pol.Shares {
			if _, has := own.Titles[id]; has && d != nil && !pol.Restricted {
				own.Offers[id] = true
				if s.Quality != "" {
					own.Quality[id] = s.Quality
				}
			}
		}
		tag := `"` + fingerprint([]any{own.STRM, own.Posters, own.titleVersion, episodes, own.Updating, pol.Episodes, own.Offers, own.Quality}) + `"`
		n.mu.RLock()
		current := n.cfg.policy(name)
		valid := peer == n.cfg.Peers[name] && current.Revision == pol.Revision && version == n.receiverVersion && n.own.Updated == own.Updated && n.cfg.catalogReady() && access.profile.Videos() == n.cfg.prefs.Videos() && slices.Equal(access.libraries, n.cfg.activeFileLibraries(current))
		n.mu.RUnlock()
		if !valid {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("NovaMesh-Updated", own.Updated.UTC().Format(time.RFC3339Nano))
		w.Header().Set("ETag", tag)
		if r.Header.Get("If-None-Match") == tag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if !pol.Episodes {
			own.Episodes = nil
		}
		json.NewEncoder(w).Encode(own)
		return
	}
	subs := r.URL.Path == "/v1/subtitles"
	var sub subtitleRequest
	verifying := r.URL.Path == "/v1/verify"
	var req verifyRequest
	var locations map[Video]string
	id := r.URL.Query().Get("id")
	if subs {
		if !pol.ShareSubtitles {
			http.NotFound(w, r)
			return
		}
		if r.URL.RawQuery != "" || strict(http.MaxBytesReader(w, r.Body, 4096), &sub) != nil || !validID.MatchString(sub.ID) || validateFormats([]Video{sub.File}, access.profile.Videos()) != nil {
			http.Error(w, "invalid", 400)
			return
		}
		id = sub.ID
		locations = map[Video]string{}
	}
	if verifying {
		if r.Method != http.MethodPost || r.URL.RawQuery != "" || strict(http.MaxBytesReader(w, r.Body, 4096), &req) != nil ||
			!validID.MatchString(req.ID) || validateFormats([]Video{req.File}, access.profile.Videos()) != nil || !req.allowed() {
			http.Error(w, "invalid verification", http.StatusBadRequest)
			return
		}
		req.chain = r.Header.Get(chainHeader) == "1"
		id = req.ID
		locations = make(map[Video]string)
	}
	share, manual := pol.Shares[id]
	if pol.Restricted {
		manual = false
		share = Share{}
	}
	if !pol.visibleTitle(own, id, selected) || d == nil || !manual && !access.offers(own.fileDirs[id]) {
		http.NotFound(w, r)
		return
	}
	if verifying || subs {
		if manual && (share.Digest == "" || slices.ContainsFunc(share.Dirs, func(dir string) bool { return !under(access.profile.Roots, dir) })) {
			http.NotFound(w, r)
			return
		}
		select {
		case verificationSlots <- struct{}{}:
			defer func() { <-verificationSlots }()
		default:
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
	}
	var files []Video
	var err error
	if manual {
		files, err = locateVideos(context.WithValue(r.Context(), videoFormatsKey{}, access.profile.Videos()), d, share.Dirs, locations)
	} else {
		var paths []mediaFile
		paths, err = n.catalog.readTitleFiles(r.Context(), own.Updated, id, access, r.URL.Query().Has("strm"))
		if err == nil {
			files, err = access.locate(r.Context(), d, paths, locations)
		}
	}
	ordered(files)
	if err != nil || share.Digest != "" && share.Digest != fingerprint(files) {
		if !verifying && (errors.Is(err, invalid) || err == nil || errors.Is(err, errNoManifest)) {
			w.Header().Set("NovaMesh-Manifest", "unavailable")
		}
		http.Error(w, "unavailable", 503)
		return
	}
	authorized := func() bool {
		n.mu.RLock()
		defer n.mu.RUnlock()
		now := n.cfg.policy(name)
		if access.profile.Videos() != n.cfg.prefs.Videos() || subs && (!now.ShareSubtitles || access.profile.Subtitles() != n.cfg.prefs.Subtitles()) {
			return false
		}
		current, ok := now.Shares[id]
		if now.Restricted {
			ok = false
		}
		if peer != n.cfg.Peers[name] || version != n.receiverVersion || n.own.Updated != own.Updated ||
			!n.cfg.catalogReady() || stale(n.own) || n.status[n.cfg.Name] != "" || ok != manual || now.Revision != pol.Revision {
			return false
		}
		if manual {
			return fingerprint(current) == fingerprint(share) && slices.Equal(n.cfg.prefs.Roots, access.profile.Roots)
		}
		return slices.Equal(n.cfg.activeFileLibraries(now), access.libraries)
	}
	if !authorized() {
		http.NotFound(w, r)
		return
	}
	if subs {
		serveSubtitles(w, r, d, sub, locations[sub.File], access.profile.Subtitles(), authorized)
		return
	}
	if verifying {
		reader, ok := d.(pieceReader)
		file := locations[req.File]
		if !ok || file == "" {
			http.NotFound(w, r)
			return
		}
		revision := fingerprint([]any{version, pol.Revision, own.Updated, file})
		ticket, ok := n.tasks.reservePiece(r.Context(), policyID(name, peer), revision, req, pol)
		if !ok {
			http.Error(w, "verification expired or exhausted", http.StatusTooManyRequests)
			return
		}
		data, err := reader.readPiece(r.Context(), file, req)
		if err != nil || uint64(len(data)) != req.Length {
			http.Error(w, "verification unavailable", http.StatusBadGateway)
			return
		}
		if !authorized() {
			http.NotFound(w, r)
			return
		}
		if ticket != "" {
			w.Header().Set(verifyHeader, ticket)
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(data)
		return
	}
	if r.URL.Query().Has("strm") {
		formats, err := normalizeFormats(r.URL.Query().Get("strm"))
		if err != nil {
			http.Error(w, "invalid", 400)
			return
		}
		names := own.streamNames(id, pol, access, manual)
		files = slices.DeleteFunc(files, func(f Video) bool { return !allows(formats, f.Name) || !names[fingerprint(f.Name)] })
		if len(files) == 0 {
			http.NotFound(w, r)
			return
		}
	}
	json.NewEncoder(w).Encode(files)
}

type shareView struct {
	VerificationMiB               int
	Peer, ID, Name, Seal, FormKey string
	Dirs, Local                   []string
	Files                         []Video
}

func (n *node) share(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 128<<10)
	if r.ParseForm() != nil {
		result(w, "请检查目录")
		return
	}
	f := r.PostForm
	name, id := f.Get("peer"), f.Get("id")
	op := r.PathValue("action")
	n.mu.RLock()
	p := n.cfg.Peers[name]
	pol := n.cfg.policy(name)
	prof, d, l := n.cfg.prefs, n.source, n.own
	version := n.receiverVersion
	binding := n.binding(localSource)
	bad := n.status[n.cfg.Name] != ""
	n.mu.RUnlock()
	if p == nil || p.grant == "" && (op != "policy" || f.Has("episodes") || f.Has("posters")) {
		result(w, "这个好友没有访问本机的权限")
		return
	}
	scope := fingerprint([]any{policyID(name, p), binding, id, pol.Revision, pol.Shares[id]})
	if op == "revoke" || op == "policy" {
		n.mu.Lock()
		if n.cfg.Peers[name] != p {
			n.mu.Unlock()
			result(w, "好友已变化")
			return
		}
		pol = n.cfg.policy(name)
		var e error
		if op == "policy" {
			e = n.saveFriendPolicy(name, f)
		} else {
			pol.Shares = maps.Clone(pol.Shares)
			delete(pol.Shares, id)
			e = n.cfg.setPolicy(name, pol)
		}
		n.mu.Unlock()
		if e != nil {
			result(w, e.Error())
			return
		}
		w.Header().Set("HX-Refresh", "true")
		w.WriteHeader(200)
		return
	}
	if pol.Restricted {
		result(w, "限定片单范围时仅可按媒体库授权文件")
		return
	}
	title, ok := l.Titles[id]
	if !ok || bad || stale(l) {
		result(w, "请先刷新片单")
		return
	}
	if d == nil || len(prof.Roots) == 0 {
		result(w, "请先在设置中配置 CD2 只读密钥和允许分享的范围")
		return
	}
	v := shareView{VerificationMiB: pol.VerificationMiB(), Peer: name, ID: id, Name: title.Name, FormKey: scope, Local: l.paths[id]}
	if op == "open" {
		v.Dirs = suggestedDirs(prof, v.Local)
		if old, ok := pol.Shares[id]; ok {
			v.Dirs = old.Dirs
		}
		render(w, "share", v)
		return
	}
	if f.Get("formKey") != scope || op != "review" && op != "grant" {
		result(w, "好友或授权状态已变化，请重新选择")
		return
	}
	for _, dir := range f["source"] {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		if !under(prof.Roots, dir) || len(v.Dirs) >= 100 {
			result(w, "目录超出允许分享的范围，或超过 100 个目录")
			return
		}
		v.Dirs = append(v.Dirs, dir)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	files, e := manifest(context.WithValue(ctx, videoFormatsKey{}, prof.Videos()), d, v.Dirs)
	if e != nil {
		result(w, e.Error())
		return
	}
	ordered(files)
	v.Files = files
	v.Seal = fingerprint([]any{scope, version, v.Dirs, files})
	if op == "review" {
		render(w, "grant", v)
		return
	}
	if !secureEqual(f.Get("seal"), v.Seal) {
		result(w, "清单或连接已变化，请重新预览")
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	updated := n.cfg.policy(name)
	if n.cfg.Peers[name] != p || version != n.receiverVersion || l.Updated != n.own.Updated || updated.Restricted || updated.Revision != pol.Revision || fingerprint(updated.Shares[id]) != fingerprint(pol.Shares[id]) {
		result(w, "授权条件已变化，请重新核对")
		return
	}
	updated.Shares = maps.Clone(updated.Shares)
	if updated.Shares == nil {
		updated.Shares = map[string]Share{}
	}
	updated.Shares[id] = Share{v.Dirs, fingerprint(files), qualities(files)}
	if e = n.cfg.setPolicy(name, updated); e != nil {
		result(w, e.Error())
		return
	}
	w.Header().Set("HX-Refresh", "true")
	w.WriteHeader(200)
}

func diffEpisodes(have, more []int) []int {
	if len(have) == 0 || len(more) == 0 {
		return nil
	}
	var missing []int
	for _, v := range more {
		if _, ok := slices.BinarySearch(have, v); !ok {
			missing = append(missing, v)
		}
	}
	return missing
}

// Collapse only consecutive episode numbers within the same season.
// Format visible sources at render time, after filtering and pagination.
func (s Source) Ranges() []string {
	var parts []string
	for v := s.Missing; len(v) > 0; {
		end := 0
		for end+1 < len(v) && v[end+1]/1000 == v[0]/1000 && v[end+1] == v[end]+1 {
			end++
		}
		label := fmt.Sprintf("S%02d E%02d", v[0]/1000, v[0]%1000)
		if end > 0 {
			label += fmt.Sprintf("–%02d", v[end]%1000)
		}
		parts = append(parts, label)
		v = v[end+1:]
	}
	return parts
}

func validEpisodes(v []int) bool {
	prev := 0
	for _, x := range v {
		if x <= prev || x < 1001 || x > 9999999 || x%1000 == 0 {
			return false
		}
		prev = x
	}
	return true
}

var epRE = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])s([0-9]{1,4})[ ._-]*e([0-9]{1,4})`)
var episodeRange = regexp.MustCompile(`(?i)^(?:[a-z0-9]|[ ._+~&-]*(?:e[0-9]|s[0-9]+[ ._-]*e[0-9])|[ ._+~&-]+[0-9]{1,3}(?:$|[^a-z0-9]))`)

// Explicit ranges and ambiguous multi-episode names are excluded even when
// the whole series is missing. Do not silently treat them as a single episode.
func ambiguousEpisode(s string) bool {
	m := epRE.FindAllStringSubmatchIndex(s, 2)
	return len(m) > 1 || len(m) == 1 && episodeRange.MatchString(s[m[0][1]:])
}

func episodeOf(s string) int {
	m := epRE.FindAllStringSubmatchIndex(s, 2)
	if len(m) != 1 || episodeRange.MatchString(s[m[0][1]:]) {
		return 0
	}
	a, _ := strconv.Atoi(s[m[0][2]:m[0][3]])
	b, _ := strconv.Atoi(s[m[0][4]:m[0][5]])
	if a < 1 || b < 1 || b > 999 {
		return 0
	}
	return 1000*a + b
}
func filesForGap(have, more []int, files []Video) ([]Video, error) {
	missing := diffEpisodes(have, more)
	var out []Video
	for _, f := range files {
		if _, ok := slices.BinarySearch(missing, episodeOf(f.Name)); ok {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("没有能明确匹配缺集编号的文件，请对照季号和版本")
	}
	return out, nil
}
func (n *node) peerSync(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("peer")
	n.mu.RLock()
	p := n.cfg.Peers[name]
	n.mu.RUnlock()
	if p == nil || p.URL == "" {
		http.NotFound(w, r)
		return
	}
	n.fetchPeer(r.Context(), name, p)
	n.updateChanges()
	if r.Context().Err() == nil {
		n.dispatchWatches(map[string]*Peer{name: p})
	}
	if r.URL.Query().Get("board") == "1" {
		w.Header().Set("HX-Trigger", "catalogChanged")
		w.WriteHeader(http.StatusOK)
		return
	}
	n.mu.RLock()
	msg := n.status[name]
	n.mu.RUnlock()
	if msg == "" {
		msg = "已同步好友片单。"
	}
	n.showFriends(w, name+" · "+msg, false)
}
