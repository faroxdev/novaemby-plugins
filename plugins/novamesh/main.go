package main

import (
	"bytes"
	"cmp"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

//go:embed web/*
var web embed.FS

var views = template.Must(template.New("app").Funcs(template.FuncMap{
	"batchLimit":     func() int { return batchLimit },
	"selectionLimit": func() int { return selectionLimit },
	"base":           func() string { return meshPath },
	"brandName":      func() string { return manifestInfo.Name },
	"pluginVersion":  func() string { return manifestInfo.Version },
	"resolution":     quality,
	"qualities":      func() []string { return []string{"4K", "1080p", "720p", "未知"} },
	"dirRow":         func(k, v string) map[string]string { return map[string]string{"Name": k, "Dir": v} },
	"count": func(n int) string {
		s := fmt.Sprint(n)
		for i := len(s) - 3; i > 0; i -= 3 {
			s = s[:i] + "," + s[i:]
		}
		return s
	},
	"kind": func(id string) string {
		if strings.HasPrefix(id, "movie/") {
			return "电影"
		}
		return "剧集"
	},
	"size": func(n int64) string { return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30)) },
}).ParseFS(web, "web/*.html"))

// Do not return a successful but incomplete page if rendering fails.
func render(w http.ResponseWriter, name string, model any) {
	var body bytes.Buffer
	if err := views.ExecuteTemplate(&body, name, model); err != nil {
		log.Printf("render %s: %T", name, err)
		http.Error(w, "页面生成失败，请刷新后重试", http.StatusInternalServerError)
		return
	}
	_, _ = body.WriteTo(w)
}

const meshPath = "/novamesh"

type node struct {
	audit           subtitleAudit
	memo            episodeMemo
	hostCatalog     nativeCatalog
	life            context.Context
	stop            context.CancelFunc
	gate            sync.Mutex
	workers         sync.WaitGroup
	afterRefresh    func()
	catalog         catalogStore
	matches         map[string]pairResult
	arrivals        map[string][]int
	arrivalVersion  uint64
	missed          atomic.Bool
	progress        scanProgress
	peerFetch       sync.Mutex
	manifests       manifestQueue
	mappingProbe    sync.Mutex
	changes         changes
	tasks           taskStore
	cfg             Config
	pairing         pairingState
	source          DirectoryReader
	receiver        Drive
	receiverVersion string
	novaVersion     uint64
	refreshCancel   context.CancelFunc
	mu              sync.RWMutex
	own             Library
	peers           map[string]Library
	status          map[string]string
	copying         sync.Mutex
}

// Refuse new background work as soon as shutdown begins. Close the databases
// only after the scan, peer requests and any ongoing transfer have stopped.
func (n *node) launch(f func()) {
	n.gate.Lock()
	defer n.gate.Unlock()
	if n.lifetime().Err() == nil {
		n.workers.Go(f)
	}
}
func (n *node) lifetime() context.Context {
	if n.life == nil {
		return context.Background()
	}
	return n.life
}

func (n *node) startRefresh() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.startRefreshLocked()
}

func (n *node) startRefreshLocked() {
	if run := n.prepareRefreshLocked(n.lifetime(), nil); run != nil {
		n.launch(func() { run() })
	}
}

// Claim the same scan slot for page actions, events and host tasks. A task
// waits for the scan result and propagates host cancellation to every RPC.
func (n *node) prepareRefresh(parent context.Context, progress func(float64)) func() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.prepareRefreshLocked(parent, progress)
}

func (n *node) prepareRefreshLocked(parent context.Context, progress func(float64)) func() error {
	if n.refreshCancel != nil || n.lifetime().Err() != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Minute)
	n.refreshCancel = cancel
	n.progress = scanProgress{ID: key()[:16], Stage: "连接片库"}
	browse, episodeBrowse := n.catalogReaders(progress != nil)
	version := n.novaVersion
	includeEpisodes := n.cfg.prefs.IndexEpisodes
	profile := n.cfg.prefs
	scoped := len(n.cfg.prefs.LibraryIDs) > 1
	return func() error {
		defer func() {
			cancel()
			n.mu.Lock()
			current := n.novaVersion == version
			if current {
				n.refreshCancel = nil
				n.progress = scanProgress{Stopped: n.progress.Stopped}
			}
			n.mu.Unlock()
			if current && n.afterRefresh != nil && n.lifetime().Err() == nil {
				n.afterRefresh()
			}
		}()
		var own Library
		var e error
		if browse == nil {
			e = errors.New("请先在「设置 → 媒体库」选择参与比对的库")
		} else {
			stage := &fileStage{db: n.catalog.db, scoped: scoped, profile: &profile}
			defer stage.close()
			own, e = scanNova(ctx, stage, browse, episodeBrowse, includeEpisodes, func(kind string, done, total int) {
				n.mu.Lock()
				if n.novaVersion == version {
					n.progress.Stage, n.progress.Done, n.progress.Total = stageLabel(kind), done, total
				}
				n.mu.Unlock()
				if progress != nil && done == 0 {
					switch kind {
					case "Movie":
						progress(5)
					case "Series":
						progress(35)
					case "Episode":
						progress(60)
					}
				}
			}, func(titles Library) {
				n.mu.Lock()
				defer n.mu.Unlock()
				if ctx.Err() == nil && n.novaVersion == version && len(n.own.Titles) == 0 {
					if err := n.indexSnapshot(localSource, titles); err != nil {
						n.status[n.cfg.Name] = "片单索引写入失败"
						return
					}
					n.own = titles
					delete(n.status, n.cfg.Name)
				}
			})
		}
		n.mu.Lock()
		if n.novaVersion != version {
			n.mu.Unlock()
			return context.Canceled
		}
		if ctx.Err() != nil {
			if err := n.finishInterruptedPass(); err != nil {
				n.status[n.cfg.Name] = "单集同步中断，请重新刷新片单"
			}
			n.mu.Unlock()
			return ctx.Err()
		}
		if e == nil && own.episodeError != "" && len(n.own.Episodes) > 0 && !n.own.Updating {
			e = errors.New("季集同步失败，保留上次完整索引 · " + own.episodeError)
		}
		if e == nil {
			if err := n.persistOwn(own); err != nil {
				log.Printf("catalog: %v", err)
				e = errors.New("本机索引保存失败，保留上次片单")
			}
		}
		if e != nil {
			if n.own.Updating {
				_ = n.finishInterruptedPass()
			}
			n.status[n.cfg.Name] = e.Error()
		} else {
			n.own = own
			n.missed.Store(false)
			n.tasks.reconcileScan(own, includeEpisodes)
			delete(n.status, n.cfg.Name)
		}
		n.progress.Stage, n.progress.Done, n.progress.Total = "同步好友", 0, 0
		snapshot := maps.Clone(n.cfg.Peers)
		n.mu.Unlock()
		if progress != nil {
			progress(90)
		}
		for name, p := range snapshot {
			if p.URL == "" {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			n.fetchPeer(ctx, name, p)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		n.updateChanges()
		if e == nil && own.episodeError == "" {
			n.dispatchWatches(snapshot)
		}
		if e != nil {
			return e
		}
		if own.episodeError != "" {
			return errors.New(own.episodeError)
		}
		return ctx.Err()
	}
}
func (n *node) fetchPeer(ctx context.Context, name string, p *Peer) {
	n.peerFetch.Lock()
	defer n.peerFetch.Unlock()
	n.mu.RLock()
	old := n.peers[name]
	formats := n.cfg.prefs.VideoFormats
	active := n.cfg.Peers[name] == p
	n.mu.RUnlock()
	if !active {
		return
	}
	var b Library
	if !stale(old) {
		b.etag = old.etag
	}
	route := "/v1/catalog"
	if formats != "" {
		route += "?strm=" + strings.ReplaceAll(formats, " ", ",")
	}
	err := remote(ctx, p, route, &b)
	if err == nil && formats != "" && !b.STRM {
		err = peerLegacy
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	if errors.Is(err, errUnchanged) {
		n.mu.Lock()
		if n.cfg.Peers[name] == p && formats == n.cfg.prefs.VideoFormats && n.peers[name].etag == old.etag {
			// A 304 may confirm a more recent successful scan of exactly the
			// same content. Preserve the source time, never use our poll time.
			if b.Updated.After(old.Updated) && !stale(b) {
				if db := n.catalog.db; db != nil {
					if _, err := db.Exec("UPDATE snapshots SET updated=? WHERE source=? AND etag=?", b.Updated.UnixNano(), name, old.etag); err != nil {
						n.status[name] = "好友索引时间更新失败"
						n.mu.Unlock()
						return
					}
				}
				old.Updated = b.Updated
				n.peers[name] = old
			}
			delete(n.status, name)
		}
		n.mu.Unlock()
		return
	}
	if err == nil && (stale(b) || !b.STRM && len(b.Titles) == 0 || len(b.Titles) > 200000) {
		err = invalid
	}
	for id, eps := range b.Episodes {
		if !strings.HasPrefix(id, "tv/") || b.Titles[id].ID != id || !validEpisodes(eps) {
			err = invalid
			break
		}
	}
	for k, t := range b.Titles {
		if t.ID != k || !validID.MatchString(k) || t.Name == "" || len(t.Name) > 1500 {
			err = invalid
			break
		}
	}
	n.mu.Lock()
	if n.cfg.Peers[name] != p || formats != n.cfg.prefs.VideoFormats {
		n.mu.Unlock()
		return
	}
	if err != nil {
		if errors.Is(err, peerHidden) || errors.Is(err, peerLegacy) {
			delete(n.peers, name)
			delete(n.matches, name)
			_ = n.catalog.drop(name)
			n.status[name] = err.Error()
		} else if errors.Is(err, peerUnconfigured) || errors.Is(err, peerNotReady) {
			n.status[name] = err.Error()
		} else {
			n.status[name] = "连接失败或清单为空"
		}
	} else if e := n.indexSnapshot(name, b); e != nil {
		log.Printf("peer catalog: %v", e)
		n.status[name] = "好友索引保存失败，保留上次片单"
	} else {
		n.peers[name] = b
		delete(n.status, name)
	}
	n.mu.Unlock()
}

var peerLegacy = errors.New("好友还未提供 STRM 校验结果，请双方升级并刷新清单")
var peerHidden = errors.New("好友当前没有向你开放片单")
var peerUnconfigured = errors.New("已连接，请好友先选择要共享的媒体库")
var peerNotReady = errors.New("已连接，请好友在「补库」页刷新片单后再同步")

func remote(ctx context.Context, p *Peer, route string, out any) error {
	r, err := http.NewRequestWithContext(ctx, "GET", p.URL+route, nil)
	if err != nil {
		return invalid
	}
	setPeerToken(r, p.token)
	lib, isCatalog := out.(*Library)
	if isCatalog && lib.etag != "" {
		r.Header.Set("If-None-Match", lib.etag)
	}
	res, e := client.Do(r)
	if e != nil {
		return errors.New("无法连接好友的服务器")
	}
	defer res.Body.Close()
	if isCatalog {
		if res.StatusCode == 304 && lib.etag != "" {
			lib.Updated, _ = time.Parse(time.RFC3339Nano, res.Header.Get("NovaMesh-Updated"))
			return errUnchanged
		}
		lib.etag = res.Header.Get("ETag")
	}
	if strings.HasPrefix(route, "/v1/manifest?") && res.StatusCode != 200 {
		if res.Header.Get("NovaMesh-Catalog") != "" {
			return peerNotReady
		}
		if res.Header.Get("NovaMesh-Manifest") == "unavailable" {
			return errors.New("好友端未找到可用文件，请核对 STRM 路径、文件数量和 SHA1")
		}
		switch res.StatusCode {
		case 429, 502, 503, 504:
			return &manifestError{code: res.StatusCode, after: retryDelay(res.Header.Get("Retry-After"))}
		}
	}
	if isCatalog && res.StatusCode == http.StatusServiceUnavailable {
		switch res.Header.Get("NovaMesh-Catalog") {
		case "restricted":
			return peerHidden
		case "unconfigured":
			return peerUnconfigured
		case "unavailable":
			return peerNotReady
		}
	}
	if res.StatusCode != 200 {
		return fmt.Errorf("好友服务器返回 HTTP %d", res.StatusCode)
	}
	return strict(res.Body, out)
}

type Source struct {
	Name, Reason, Quality string
	Missing               []int
	Allowed               bool
}
type Row struct {
	Title
	Sources       []Source
	LocalPoster   bool
	ItemID        string
	PosterPeers   []string
	Conflict      bool
	ConflictYears string
	Available     bool
}

// Apply the same decision to filtered rows, cross-page picks and submission.
func yearConflict(own Library, peers []Library, id string) bool {
	lo, hi := sourceYears(own, peers, id)
	return lo > 0 && hi-lo > 1
}
func sourceYears(own Library, peers []Library, id string) (int, int) {
	lo, hi := own.Titles[id].Year, own.Titles[id].Year
	for i := range peers {
		year := peers[i].Titles[id].Year
		if year <= 0 {
			continue
		}
		if lo <= 0 || year < lo {
			lo = year
		}
		hi = max(year, hi)
	}
	return lo, hi
}

type Shell struct {
	Node, Active string
}

func (n *node) shell(active string) Shell { return Shell{n.cfg.alias(), active} }

type boardPick struct {
	ID, Name, Peer string
}

type Page struct {
	Pickable     int
	Picks        []boardPick
	Destinations map[string]string
	State        SyncView
	Pairs        []Comparison
	Shell
	Ready, Configured, HasCatalog, Syncing      bool
	HasShareDirs, HasDestinations               bool
	Updated, Query, Type, Peer, Filter, Quality string

	allPeers  []Library
	Hidden    map[string]string
	Best      bool
	Confirmed bool
	Missing   int
	CanBatch  bool
	ListView  bool

	Movies, Series, Multi, Total, PageNo, Pages, Prev, Next int
	Peers                                                   []string
	Issues                                                  []string
	Rows                                                    []*Row
}

func (v Page) HasEpisodes() bool {
	return slices.ContainsFunc(v.Pairs, func(p Comparison) bool { return p.Episodes && p.Comparable > 0 })
}
func (v Page) WholeSeries() int { return v.Series - v.Missing }

func conflict(a, b Title) bool {
	return a.Year > 0 && b.Year > 0 && (a.Year-b.Year > 1 || b.Year-a.Year > 1)
}

// The catalog maps are replaced as snapshots. Keep the lock only while
// collecting references, never during search, sorting or rendering.
type boardPeer struct {
	name, reason string
	library      Library
	gaps         map[string][]int
	resolved     map[string][]int
}

func (p boardPeer) source(id string, missing []int, pending map[string]string) Source {
	src := Source{Name: p.name, Missing: missing, Quality: p.library.Quality[id], Reason: p.reason}
	if src.Reason != "请刷新" {
		switch {
		case pending[id] != "":
			src.Reason = "查看转存"
		case !p.library.Offers[id] && p.library.Updating:
			src.Reason = "好友正在更新索引"
		case !p.library.Offers[id]:
			src.Reason = "暂无可转存文件"
		}
	}
	src.Allowed = src.Reason == ""
	return src
}

func (n *node) page(r *http.Request) Page {
	q := r.URL.Query()
	n.mu.RLock()
	v := Page{Shell: n.shell("补库"), Filter: q.Get("filter"), Quality: q.Get("quality"), Configured: n.cfg.catalogReady(), HasCatalog: len(n.own.Titles) > 0, Syncing: n.refreshCancel != nil, Query: q.Get("q"), Type: q.Get("type"), Peer: q.Get("peer"), Updated: "同步中"}
	v.Confirmed = q.Get("confirmed") == "1"
	v.Hidden = n.cfg.prefs.Hidden
	v.Best = n.cfg.prefs.Rule.Best
	for _, other := range n.peers {
		v.allPeers = append(v.allPeers, other)
	}
	v.HasShareDirs = len(n.cfg.prefs.Roots) > 0
	v.Destinations = n.cfg.Destinations
	v.HasDestinations = len(n.cfg.Destinations) > 0
	if !n.cfg.catalogReady() {
		v.Updated = "尚未配置"
	} else if !n.own.Updated.IsZero() {
		v.Updated = n.own.Updated.Local().Format("01-02 15:04")
	}
	for k, p := range n.cfg.Peers {
		if p.URL != "" {
			v.Peers = append(v.Peers, k)
		}
	}
	sortPeers(v.Peers, n.cfg.prefs.Rule.Priority)
	v.Ready = v.HasCatalog && len(n.peers) > 0
	v.State = n.syncView()
	if n.missed.Load() {
		v.Issues = append(v.Issues, "部分入库事件未能核对，请刷新清单。")
	}
	if v.Peer != "" && !slices.Contains(v.Peers, v.Peer) {
		v.Peer = ""
	}
	if !v.HasCatalog && !v.Syncing && v.Configured {
		v.Updated = "等待同步"
	}
	for k, msg := range n.status {
		if (!v.Configured && k == n.cfg.Name) || (!v.State.Manual && k != n.cfg.Name && (msg == peerNotReady.Error() || msg == peerUnconfigured.Error())) {
			continue
		}
		label := k
		if k == n.cfg.Name {
			label = "本机"
		}
		v.Issues = append(v.Issues, label+" · "+msg)
	}
	own := n.own
	if v.HasCatalog && !v.Syncing && stale(own) && n.status[n.cfg.Name] == "" {
		v.Issues = append(v.Issues, "本机片单已过期，点击「刷新清单」后再比对。")
	}
	var peers []boardPeer
	if len(v.Peers) == 1 {
		v.Peer = v.Peers[0]
	}
	if v.HasCatalog {
		for _, name := range v.Peers {
			if v.Peer != "" && name != v.Peer {
				continue
			}
			peer, ok := n.peers[name]
			if !ok || len(peer.Titles) == 0 && !peer.STRM {
				continue
			}
			if !v.Syncing && stale(peer) && n.status[name] == "" {
				v.Issues = append(v.Issues, name+" 的片单已过期。请好友刷新清单，再到「好友」页同步。")
			}
			match := n.comparison(name)
			if match.Name != "" {
				v.Pairs = append(v.Pairs, match.Comparison)
			}
			p := boardPeer{name: name, library: peer, gaps: match.Need, resolved: match.resolved}
			switch {
			case stale(peer) || stale(own) || n.status[n.cfg.Name] != "" || n.status[name] != "":
				p.reason = "请刷新"
			case n.receiver == nil || !v.HasDestinations:
				p.reason = "配置接收"
			}
			peers = append(peers, p)
		}
	}
	n.mu.RUnlock()
	sort.Strings(v.Issues)
	v.PageNo, _ = strconv.Atoi(q.Get("page"))
	if r.URL.Path == "/rows" && q.Get("select") == "1" {
		v.Picks = []boardPick{}
	}
	v.fillRows(own, peers, n.tasks.pending())
	return v
}

// Rank each work once. Expand the per-friend controls and poster links
// only for the visible page, even when the catalogs barely overlap.
func (v *Page) fillRows(own Library, peers []boardPeer, pending map[string]string) {
	type candidate struct {
		Title
		count             int
		first             int32
		missing, conflict bool
	}
	largest, total := 0, 0
	for _, p := range peers {
		largest = max(largest, len(p.gaps))
		total += len(p.gaps)
	}
	capacity := min(total, 2*largest)
	items := make([]candidate, 0, capacity)
	var positions map[string]int
	if len(peers) > 1 {
		positions = make(map[string]int, capacity)
	}
	quality := func(p boardPeer, id string) bool {
		if v.Quality == "" || !v.Confirmed && p.library.Offers[id] && p.library.Quality[id] == "" && !yearConflict(own, v.allPeers, id) {
			return true
		}
		for q := range strings.SplitSeq(p.library.Quality[id], " / ") {
			if q == v.Quality {
				return true
			}
		}
		return false
	}
	for iPeer, p := range peers {
		for id, missing := range p.gaps {
			if now, ok := p.resolved[id]; ok {
				if len(now) == 0 {
					continue
				}
				missing = now
			}
			if v.Hidden[id] != "" || !quality(p, id) {
				continue
			}
			t := p.library.Titles[id]
			src := p.source(id, missing, pending)
			i, exists := positions[id]
			if !exists {
				i = len(items)
				items = append(items, candidate{Title: t, missing: len(missing) > 0})
				if positions != nil {
					positions[id] = i
				}
			}
			x := &items[i]
			x.count++
			if x.first == 0 && src.Allowed {
				x.conflict = yearConflict(own, v.allPeers, id)
				x.first = int32(iPeer + 1)
			}
		}
	}
	query := strings.ToLower(strings.TrimSpace(v.Query))
	filtered := items[:0]
	for _, x := range items {
		if strings.HasPrefix(x.ID, "movie/") {
			v.Movies++
		} else {
			v.Series++
		}
		if x.count > 1 {
			v.Multi++
		}
		if x.missing {
			v.Missing++
		}
		ready := x.first != 0 && !x.conflict
		switch {
		case v.Filter == "whole" && x.missing, v.Filter == "episodes" && !x.missing,
			v.Filter == "ready" && !ready, v.Filter == "blocked" && ready:
			continue
		case v.Type != "" && !strings.HasPrefix(x.ID, v.Type+"/"):
			continue
		case query != "" && !strings.Contains(strings.ToLower(x.Name+" "+strconv.Itoa(x.Year)+" "+x.ID), query):
			continue
		}
		if ready {
			v.Pickable++
		}
		filtered = append(filtered, x)
	}
	slices.SortFunc(filtered, func(a, b candidate) int {
		if a.count != b.count {
			return cmp.Compare(b.count, a.count)
		}
		if a.Year != b.Year {
			return cmp.Compare(b.Year, a.Year)
		}
		return cmp.Compare(a.ID, b.ID)
	})
	// Cross-page selection follows the same filters and order as the board.
	// Only send the first allowed source. No covers, paths or episode lists.
	if v.Picks != nil {
		for _, x := range filtered {
			if x.first == 0 || x.conflict {
				continue
			}
			v.Picks = append(v.Picks, boardPick{x.ID, x.Name, peers[x.first-1].name})
			if len(v.Picks) == selectionLimit {
				break
			}
		}
		return
	}
	const pageSize = 30
	v.Total = len(filtered)
	v.Pages = max(1, (v.Total+pageSize-1)/pageSize)
	v.PageNo = min(v.Pages, max(v.PageNo, 1))
	v.Prev, v.Next = v.PageNo-1, v.PageNo+1
	artwork := 0
	for _, x := range filtered[(v.PageNo-1)*pageSize : min(v.PageNo*pageSize, v.Total)] {
		r := &Row{Title: x.Title, Available: x.first != 0, Conflict: x.conflict, LocalPoster: len(own.paths[x.ID]) > 0, Sources: make([]Source, 0, x.count)}
		lo, hi := sourceYears(own, v.allPeers, x.ID)
		if lo > 0 && hi-lo > 1 {
			r.Conflict = true
			r.ConflictYears = fmt.Sprintf("%d 与 %d", lo, hi)
		}
		for _, p := range peers {
			missing, ok := p.gaps[x.ID]
			if now, changed := p.resolved[x.ID]; changed {
				missing, ok = now, len(now) != 0
			}
			if !ok || !quality(p, x.ID) {
				continue
			}
			if len(r.PosterPeers) < 3 && p.library.Posters {
				r.PosterPeers = append(r.PosterPeers, p.name)
			}
			r.Sources = append(r.Sources, p.source(x.ID, missing, pending))
		}
		if id := own.itemIDs[x.ID]; hostObjectID.MatchString(id) && own.Titles[x.ID].ID == x.ID {
			r.ItemID = id
		}
		if !r.Conflict && (r.LocalPoster || len(r.PosterPeers) > 0 || r.ItemID != "") {
			artwork++
		}
		v.CanBatch = v.CanBatch || (r.Available && !r.Conflict)
		v.Rows = append(v.Rows, r)
	}
	v.ListView = artwork*2 < len(v.Rows)
}

func (n *node) routes() http.Handler {
	mux := http.NewServeMux()
	assets, _ := fs.Sub(web, "web/assets")
	mux.Handle("GET /assets/{file}", http.StripPrefix("/assets/", http.FileServerFS(assets)))
	mux.HandleFunc("GET /v1/catalog", n.public)
	mux.HandleFunc("GET /v1/manifest", n.public)
	mux.HandleFunc("POST /v1/verify", n.public)
	mux.HandleFunc("POST /v1/subtitles", n.public)
	admin := http.NewServeMux()
	admin.HandleFunc("GET /poster", n.poster)
	mux.HandleFunc("GET /v1/poster", n.public)
	admin.HandleFunc("GET /settings", n.settings)
	admin.HandleFunc("POST /settings/{service}", n.settings)

	admin.HandleFunc("GET /sync-state", n.syncStatus)
	admin.HandleFunc("GET /updates", n.updates)
	admin.HandleFunc("POST /updates", n.updates)
	admin.HandleFunc("GET /tasks", n.jobPage)
	admin.HandleFunc("POST /tasks/delete", n.jobPage)
	admin.HandleFunc("POST /tasks/cancel", n.jobPage)
	admin.HandleFunc("POST /tasks/queue", n.jobPage)
	admin.HandleFunc("POST /peer-sync", n.peerSync)
	admin.HandleFunc("POST /share/{action}", n.share)
	admin.HandleFunc("POST /infer", n.infer)
	admin.HandleFunc("POST /check-sources", n.checkSources)

	admin.HandleFunc("GET /directories", n.directories)
	admin.HandleFunc("GET /friends", n.friends)
	admin.HandleFunc("POST /friends/{action}", n.friendAction)
	mux.HandleFunc("POST /v1/pair/request", n.requestPair)
	mux.HandleFunc("POST /v1/pair/accept", n.acceptPair)
	admin.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		if q := r.URL.Query(); q.Get("view") == "give" {
			dest := "/friends"
			if peer := q.Get("peer"); slug.MatchString(peer) {
				dest += "#permissions-" + peer
			}
			http.Redirect(w, r, dest, http.StatusSeeOther)
			return
		}
		render(w, "index.html", n.page(r))
	})
	admin.HandleFunc("GET /rows", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("select") == "1" {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			if q.Get("view") == "give" {
				fmt.Fprint(w, "[]")
				return
			}
			json.NewEncoder(w).Encode(n.page(r).Picks)
			return
		}
		q.Del("view")
		if q.Get("filter") == "shared" {
			q.Del("filter")
		}
		for k, v := range q {
			if len(v) == 1 && v[0] == "" {
				q.Del(k)
			}
		}
		w.Header().Set("HX-Replace-Url", meshPath+"/?"+q.Encode())
		render(w, "dashboard", n.page(r))
	})
	admin.HandleFunc("POST /refresh", func(w http.ResponseWriter, r *http.Request) {
		// A click in an old tab must never cancel a newer scan.
		if q := r.URL.Query(); q.Has("stop") {
			n.mu.Lock()
			active := n.refreshCancel != nil && n.progress.ID != "" && n.progress.ID == q.Get("stop")
			if active {
				n.progress.Stopped = true
				n.refreshCancel()
			}
			n.mu.Unlock()
			if active {
				fmt.Fprint(w, "正在停止同步…")
			} else {
				fmt.Fprint(w, "这次同步已结束")
			}
			return
		}
		r.ParseForm()
		r.URL.RawQuery = r.PostForm.Encode()
		n.startRefresh()
		render(w, "dashboard", n.page(r))
	})
	admin.HandleFunc("GET /tasks/subtitles", n.auditSubtitles)
	admin.HandleFunc("POST /tasks/subtitles", n.auditSubtitles)
	admin.HandleFunc("POST /queue", n.transfer)
	admin.HandleFunc("POST /preview", n.transfer)
	admin.HandleFunc("POST /receive", n.transfer)
	mux.Handle("/", n.requireSetup(admin))
	return http.NewCrossOriginProtection().Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' blob:; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; form-action 'self'")
		mux.ServeHTTP(w, r)
	}))
}
