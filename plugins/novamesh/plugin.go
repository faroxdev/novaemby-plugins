package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

//go:embed manifest.json
var meshManifest []byte

type pluginManifest struct {
	Name, Version string
	Routes        []struct{ Method, Path, Auth string }
}

var manifestInfo = func() pluginManifest {
	var m pluginManifest
	if json.Unmarshal(meshManifest, &m) != nil || m.Name == "" || m.Version == "" || len(m.Routes) == 0 {
		panic("invalid manifest")
	}
	return m
}()

type meshApp struct {
	n       *node
	handler http.Handler
	dirty   chan struct{}
	items   chan itemEvent
}

// Use an installation-local identity, independent of the public alias.
func (a *meshApp) openHost(dir, serverID string, catalog nativeCatalog) error {
	if !filepath.IsAbs(dir) {
		return invalid
	}
	file := filepath.Join(dir, "node.json")
	cfg := Config{hostID: serverID}
	raw, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		cfg.Name = "mesh-" + key()[:10]
		if err := atomicJSON(file, cfg.Name); err != nil {
			return err
		}
	} else if err != nil || json.Unmarshal(raw, &cfg.Name) != nil || !slug.MatchString(cfg.Name) {
		return invalid
	}
	// Use the old directory layout for snapshots, profiles and tasks, but
	// never load credentials from a previous plugin version.
	cfg.dataDir = filepath.Join(dir, "data")
	if err := cfg.loadPairs(file); err != nil {
		return err
	}
	if err := cfg.loadProfile(); err != nil {
		return err
	}
	if cfg.prefs.ServerID != serverID {
		// Never reuse a selection when restoring a backup onto another host.
		cfg.prefs.LibraryIDs = nil
		cfg.prefs.Policies = nil
	}
	n := &node{cfg: cfg, hostCatalog: catalog, status: map[string]string{}, peers: map[string]Library{}}
	n.setDrives()
	if err := n.tasks.open(filepath.Join(cfg.dataDir, cfg.Name+".tasks.db")); err != nil {
		return err
	}
	if err := n.openCatalog(); err != nil {
		n.tasks.db.Close()
		return err
	}
	if len(n.arrivals) > 0 {
		n.tasks.reconcileArrivals(n.own, n.cfg.prefs.IndexEpisodes, n.arrivals)
	}
	n.life, n.stop = context.WithCancel(context.Background())
	a.n = n
	a.handler = n.routes()
	a.dirty = make(chan struct{}, 1)
	a.items = make(chan itemEvent, 2048)
	return nil
}

func (a *meshApp) init(h *sdk.Host) error {
	if err := a.openHost(h.DataDir(), h.Server().ID, sdkCatalog{h}); err != nil {
		return err
	}
	if err := a.applyDriveConfig(h.Config(), false); err != nil {
		// The catalog remains usable even if migrated CD2 settings are invalid.
		h.Warn("CD2 未启用", "reason", err.Error())
	}
	a.n.afterRefresh = func() { a.reportSetup(h) }
	a.reportSetup(h)
	a.n.launch(a.n.watchPeers)
	a.n.launch(a.schedule)
	a.n.launch(a.watchItems)
	return nil
}

func (a *meshApp) shutdown(_ *sdk.Host) {
	n := a.n
	if n == nil {
		return
	}
	n.gate.Lock()
	if n.stop != nil {
		n.stop()
	}
	n.gate.Unlock()
	n.mu.Lock()
	if n.refreshCancel != nil {
		n.refreshCancel()
	}
	n.mu.Unlock()
	n.tasks.mu.Lock()
	if n.tasks.wake != nil {
		n.tasks.wake.Stop()
	}
	if n.tasks.cancel != nil {
		n.tasks.cancel()
	}
	n.tasks.mu.Unlock()
	n.workers.Wait()
	n.catalog.db.Close()
	n.tasks.db.Close()
}

// NovaEmby exposes native task results and plugin logs to its MCP client.
// No titles, names, paths, addresses, secrets or raw errors belong here.
func (n *node) setupSummary() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	c := &n.cfg
	if c.PublicURL == "" || c.prefs.Alias == "" {
		return "打开 /novamesh，设置主机名和好友可访问的 HTTPS 外网地址。仅比对片单无需配置 CD2。"
	}
	if !c.catalogReady() {
		return "主机已设置。在 /novamesh/settings#nova 勾选要与好友比对的实体库，点「保存并同步」。"
	}
	mode := "手动"
	if c.prefs.Minutes > 0 {
		mode = "自动"
	}
	state := fmt.Sprintf("已选 %d 个库，%s同步。", len(c.prefs.LibraryIDs), mode)
	switch {
	case n.refreshCancel != nil:
		state += "片单同步中，请等待完成。"
	case n.status[c.Name] != "" || len(n.own.Titles) == 0 || stale(n.own):
		state += "在 /novamesh/ 点「刷新清单」，查看同步提示。"
	case len(c.Peers) == 0:
		state += "在 /novamesh/friends 生成或粘贴邀请链接，双方核对校验码后批准。"
	default:
		waiting := 0
		for name := range c.Peers {
			if n.status[name] != "" || stale(n.peers[name]) {
				waiting++
			}
		}
		if waiting > 0 {
			state += fmt.Sprintf("%d 位好友的片单待更新。在 /novamesh/friends 点「同步好友」，必要时请对方刷新片单。", waiting)
		} else {
			state += "可在 /novamesh/ 查看本机与好友的片库差异。"
		}
	}
	if n.own.episodeError == legacyIndexTooLarge {
		state += legacyIndexTooLarge
	} else if c.prefs.IndexEpisodes && n.own.episodeError != "" {
		state += "单集记录不完整，请在「设置 → 媒体库」查看同步提示。"
	}
	switch {
	case n.source == nil && n.receiver == nil:
		state += "仅比片单无需 CD2。需要传文件时在 NovaEmby 插件设置填写相应密钥。"
	case n.source != nil && len(c.prefs.Roots) == 0 && n.receiver != nil && len(c.prefs.Dirs) == 0:
		state += "在 /novamesh/settings#storage 设置分享和接收目录。"
	case n.source != nil && len(c.prefs.Roots) == 0:
		state += "如需分享，在 /novamesh/settings#storage 选择分享目录。"
	case n.receiver != nil && len(c.prefs.Dirs) == 0:
		state += "如需接收，在 /novamesh/settings#storage 选择接收目录。"
	default:
		state += "已填写 CD2 目录，未测试写入或秒传。"
	}
	return state
}

func (a *meshApp) reportSetup(h *sdk.Host) string {
	text := a.n.setupSummary()
	if h != nil {
		h.Info("NovaMesh 配置检查 · " + text)
	}
	return text
}
func (a *meshApp) guideTask(h *sdk.Host, _ *sdk.Task) (string, error) {
	return a.reportSetup(h), nil
}

func (a *meshApp) syncTask(h *sdk.Host, task *sdk.Task) (string, error) {
	n := a.n
	n.mu.RLock()
	enabled := n.cfg.catalogReady() && n.cfg.prefs.Minutes > 0
	n.mu.RUnlock()
	if !enabled {
		return "", sdk.Skip("未选择媒体库或已设置为手动同步")
	}
	run := n.prepareRefresh(task.Context, task.Progress)
	if run == nil {
		return "", sdk.Skip("片单正在同步")
	}
	if err := run(); err != nil {
		if errors.Is(err, context.Canceled) {
			return "", sdk.Skip("本次同步已停止")
		}
		return "", err
	}
	n.mu.RLock()
	count, failures := len(n.own.Titles), len(n.status)
	n.mu.RUnlock()
	task.Progress(100)
	h.Info("片单同步完成", "titles", count, "issues", failures)
	return fmt.Sprintf("已同步 %d 部作品，%d 个节点需检查", count, failures), nil
}

// Only selected libraries can invalidate the catalog. Events may be dropped,
// so the host's CatalogSync task also performs periodic reconciliation.
func (a *meshApp) changed(_ *sdk.Host, ev sdk.Event) {
	var payload struct{ LibraryID json.RawMessage }
	a.n.mu.RLock()
	defer a.n.mu.RUnlock()
	if !a.n.cfg.catalogReady() || ev.Decode(&payload) != nil {
		return
	}
	id := rawID(payload.LibraryID)
	if id != "" && id != "null" && !slices.Contains(a.n.cfg.prefs.LibraryIDs, id) {
		return
	}
	if a.itemChange(ev, id) {
		return
	}
	a.n.memo.invalidate("")
	if a.n.cfg.prefs.Minutes == 0 {
		return
	}
	select {
	case a.dirty <- struct{}{}:
	default:
	}
}
func (a *meshApp) schedule() {
	n := a.n
	n.mu.RLock()
	initial := n.cfg.catalogReady() && n.cfg.prefs.Minutes > 0 && (n.own.episodeError != "" || stale(n.own))
	n.mu.RUnlock()
	if initial {
		n.startRefresh()
	}
	var timer <-chan time.Time
	for {
		select {
		case <-n.lifetime().Done():
			return
		case <-a.dirty:
			if timer == nil {
				timer = time.After(30 * time.Second)
			}
		case <-timer:
			timer = nil
			n.mu.RLock()
			enabled := n.cfg.catalogReady() && n.cfg.prefs.Minutes > 0
			delay := 5*time.Minute - time.Since(n.own.Updated)
			busy := n.refreshCancel != nil
			n.mu.RUnlock()
			if !enabled {
				continue
			}
			if busy || delay > 0 {
				timer = time.After(max(delay, 15*time.Second))
			} else {
				n.startRefresh()
			}
		}
	}
}

func peerRoute(method, path string) bool {
	switch method + " " + path {
	case "GET /v1/catalog", "GET /v1/poster", "GET /v1/manifest", "POST /v1/verify", "POST /v1/subtitles", "POST /v1/pair/request", "POST /v1/pair/accept":
		return true
	}
	return false
}

// The SDK only selects routes declared in the manifest. Check the actual
// path again before dispatch so a peer can never reach an admin handler.
func (a *meshApp) serve(h *sdk.Host, r *sdk.Request) *sdk.Response {
	p := strings.TrimPrefix(r.Path, meshPath)
	if p == r.Path || strings.ContainsAny(p, "?#%\\") || strings.Contains(p, "..") || strings.Contains(p, "//") {
		return sdk.Status(404)
	}
	if p == "" {
		p = "/"
	}
	if !strings.HasPrefix(p, "/") {
		return sdk.Status(404)
	}
	peer := peerRoute(r.Method, p)
	if !peer {
		if r.User == nil {
			return sdk.Status(401)
		}
		if !r.User.IsAdmin {
			return sdk.Status(403)
		}
	}
	req, err := http.NewRequestWithContext(r.Context, r.Method, "http://localhost"+p, bytes.NewReader(r.Body))
	if err != nil {
		return sdk.Status(400)
	}
	req.URL.RawQuery = r.Query.Encode()
	// The host authenticates admin routes and checks the browser's CSRF
	// cookie/header pair before SDK dispatch. The credential itself need not
	// reach the plugin. Preserve fetch metadata for CrossOriginProtection.
	for _, key := range []string{"Content-Type", "HX-Request", "If-None-Match", "Sec-Fetch-Site"} {
		if v := r.Header.Get(key); v != "" {
			req.Header.Set(key, v)
		}
	}
	if peer {
		token := r.Header.Get("X-NovaMesh-Token")
		if !validKey(token) {
			return sdk.Status(401)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if p == "/v1/verify" && r.Header.Get(chainHeader) == "1" {
			req.Header.Set(chainHeader, "1")
		}
	}
	w := httptest.NewRecorder()
	// Templates can write leading whitespace before the first HTML tag.
	if !peer && !strings.HasPrefix(p, "/assets/") && p != "/directories" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
	}
	a.handler.ServeHTTP(w, req)
	if h != nil && w.Code == http.StatusOK && r.Method == "POST" {
		switch p {
		case "/settings/setup", "/settings/libraries", "/settings/profile", "/friends/approve", "/friends/remove", "/peer-sync", "/v1/pair/accept":
			a.reportSetup(h)
		}
	}
	hdr := w.Header()
	hdr.Del("Set-Cookie")
	hdr.Set("Content-Security-Policy", strings.ReplaceAll(hdr.Get("Content-Security-Policy"), "frame-ancestors 'none'", "frame-ancestors 'self'"))
	for _, k := range []string{"HX-Redirect", "Location"} {
		if u := hdr.Get(k); strings.HasPrefix(u, "/") {
			hdr.Set(k, meshPath+u)
		}
	}
	return &sdk.Response{Status: w.Code, Header: hdr, Body: w.Body.Bytes()}
}
func (a *meshApp) plugin() *sdk.Plugin {
	routes := map[string]sdk.HandlerFunc{}
	for _, r := range manifestInfo.Routes {
		auth := "admin"
		if peerRoute(r.Method, strings.TrimPrefix(r.Path, meshPath)) {
			auth = "none"
		}
		if r.Auth != auth || !strings.HasPrefix(r.Path, meshPath) {
			panic("invalid route permission")
		}
		routes[r.Method+" "+r.Path] = a.serve
	}
	return &sdk.Plugin{OnInit: a.init, OnConfigure: a.configure, OnShutdown: a.shutdown, OnEvent: a.changed, Routes: routes, Tasks: map[string]sdk.TaskFunc{"CatalogSync": a.syncTask, "SetupGuide": a.guideTask}}
}

// The host terminates a plugin at 256 MiB RSS. Leave room outside the
// Go heap for SQLite, the executable and temporary SDK message buffers.
// Respect a lower memory budget supplied by the host.
func limitMemory() {
	const budget = 144 << 20
	if debug.SetMemoryLimit(-1) > budget {
		debug.SetMemoryLimit(budget)
	}
}

func main() {
	limitMemory()
	sdk.Run(new(meshApp).plugin())
}
