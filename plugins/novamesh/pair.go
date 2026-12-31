package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const lifetime = 15 * time.Minute

type storedPair struct {
	URL, Token, Grant string
}

func validOrigin(s string) bool {
	u, e := url.Parse(s)
	if e != nil || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if port := u.Port(); port != "" {
		if v, err := strconv.ParseUint(port, 10, 16); err != nil || v == 0 {
			return false
		}
	}
	return len(s) <= 512 && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && (s == "https://"+u.Host || s == "https://"+u.Host+meshPath) && !strings.ContainsAny(s, "#?@")
}

func (c *Config) validPublicURL(s string) bool { return s == "" || validOrigin(s) }
func key() string                              { var b [32]byte; rand.Read(b[:]); return hex.EncodeToString(b[:]) }
func validKey(s string) bool                   { _, e := hex.DecodeString(s); return len(s) == 64 && e == nil }
func (c *Config) loadPairs(file string) error {
	c.PublicURL = strings.TrimSuffix(c.PublicURL, "/")
	if !c.validPublicURL(c.PublicURL) {
		return errors.New("PublicURL 必须为 HTTPS 根地址")
	}
	if c.Peers == nil {
		c.Peers = map[string]*Peer{}
	}
	c.pairFile = filepath.Join(filepath.Dir(file), "data", c.Name+".friends.json")
	b, e := os.ReadFile(c.pairFile)
	if errors.Is(e, os.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	var list map[string]storedPair
	if json.Unmarshal(b, &list) != nil {
		return invalid
	}
	for name, v := range list {
		if _, ok := c.Peers[name]; ok || !slug.MatchString(name) || !validOrigin(v.URL) || v.URL == c.PublicURL || !validKey(v.Token) || !validKey(v.Grant) {
			return errors.New("好友配置无效或重复")
		}
		c.Peers[name] = &Peer{Endpoint: Endpoint{URL: v.URL, token: v.Token}, grant: v.Grant}
	}
	return nil
}

// Caller holds n.mu. Publish changes only after the private file is replaced.
func (n *node) savePair(name string, p *Peer) error {
	next := maps.Clone(n.cfg.Peers)
	if p == nil {
		delete(next, name)
	} else {
		next[name] = p
	}
	list := map[string]storedPair{}
	for k, x := range next {
		list[k] = storedPair{x.URL, x.token, x.grant}
	}
	if err := atomicJSON(n.cfg.pairFile, list); err != nil {
		return err
	}
	n.cfg.Peers = next
	delete(n.peers, name)
	delete(n.matches, name)
	if p == nil {
		if err := n.catalog.drop(name); err != nil {
			n.status[name] = "已撤销授权，旧索引清理失败"
			return nil
		}
	}
	delete(n.status, name)
	if p != nil && n.cfg.prefs.Minutes > 0 {
		n.launch(func() { n.fetchPeer(n.lifetime(), name, p) })
	}
	return nil
}

type identity struct{ Name, URL string }
type handshake struct {
	identity
	ID, Stage, Invite, Challenge, Grant string
	Until                               time.Time
}

func (h *handshake) Check() string {
	sum := sha256.Sum256([]byte(h.Challenge))
	return hex.EncodeToString(sum[:5])
}

type pairingState struct {
	active  *handshake
	receipt *handshake
}

func (n *node) current() *handshake {
	if h := n.pairing.active; h != nil && !time.Now().Before(h.Until) {
		n.pairing.active = nil
	}
	return n.pairing.active
}
func (n *node) available(i identity) bool {
	local := n.cfg.PublicURL
	if !validOrigin(i.URL) || !slug.MatchString(i.Name) || local == "" || i.Name == n.cfg.alias() || i.Name == n.cfg.Name || strings.EqualFold(i.URL, local) || n.cfg.Peers[i.Name] != nil {
		return false
	}
	for _, p := range n.cfg.Peers {
		if strings.EqualFold(p.URL, i.URL) {
			return false
		}
	}
	return true
}

type pairMessage struct {
	identity
	Secret string
}

func (n *node) send(ctx context.Context, target, route, bearer, value string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	n.mu.RLock()
	b, _ := json.Marshal(pairMessage{identity{n.cfg.alias(), n.cfg.PublicURL}, value})
	n.mu.RUnlock()
	req, e := http.NewRequestWithContext(ctx, "POST", target+"/v1/pair/"+route, bytes.NewReader(b))
	if e != nil {
		return "", invalid
	}
	setPeerToken(req, bearer)
	req.Header.Set("Content-Type", "application/json")
	res, e := client.Do(req)
	if e != nil {
		return "", invalid
	}
	defer res.Body.Close()
	var reply struct{ Grant string }
	if res.StatusCode != 200 || strict(res.Body, &reply) != nil {
		return "", invalid
	}
	return reply.Grant, nil
}
func readPair(w http.ResponseWriter, r *http.Request) (pairMessage, string, bool) {
	var m pairMessage
	auth, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || !validKey(auth) || strict(http.MaxBytesReader(w, r.Body, 2048), &m) != nil || !validKey(m.Secret) {
		http.Error(w, "invalid", 400)
		return m, "", false
	}
	w.Header().Set("Content-Type", "application/json")
	return m, auth, true
}
func (n *node) requestPair(w http.ResponseWriter, r *http.Request) {
	m, auth, ok := readPair(w, r)
	if !ok {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	h := n.current()
	if h == nil || h.Stage != "invite" || !secureEqual(h.Invite, auth) || !n.available(m.identity) {
		http.Error(w, "invalid", 403)
		return
	}
	n.pairing.active = &handshake{identity: m.identity, Stage: "review", ID: key(), Challenge: m.Secret, Grant: key(), Until: h.Until}
	w.Write([]byte("{}"))
}
func (n *node) acceptPair(w http.ResponseWriter, r *http.Request) {
	m, auth, ok := readPair(w, r)
	if !ok {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	h := n.current()
	// Allow an identical callback to recover from a lost response.
	if old := n.pairing.receipt; old != nil && time.Now().Before(old.Until) && old.identity == m.identity && secureEqual(old.Challenge, auth) {
		p := n.cfg.Peers[old.Name]
		if p == nil || !secureEqual(p.grant, old.Grant) || !secureEqual(p.token, m.Secret) {
			http.Error(w, "invalid", 403)
			return
		}
		h = old
	} else {
		if h == nil || h.Stage != "waiting" || m.identity != h.identity || !secureEqual(h.Challenge, auth) || !n.available(m.identity) {
			http.Error(w, "invalid", 403)
			return
		}
		if n.savePair(h.Name, &Peer{Endpoint: Endpoint{URL: h.URL, token: m.Secret}, grant: h.Grant}) != nil {
			http.Error(w, "save failed", 500)
			return
		}
		n.pairing.receipt = h
		n.pairing.active = nil
	}
	json.NewEncoder(w).Encode(map[string]string{"Grant": h.Grant})
}

type peerInfo struct {
	PolicyKey, FileStatus string
	LibraryIDs            []string
	CanGrant, Suspended   bool
	Policy
	Name, Status       string
	Dirs               map[string]string
	CanShare, Compared bool
	Titles             Book
	Mine, Theirs       int
}

func (p peerInfo) Granted(id string) bool {
	return !p.Suspended && slices.Contains(p.FileLibraries, id)
}
func (peerInfo) DirectoryPrompt() string { return "沿用本机默认设置" }

type friendView struct {
	Info map[string]peerInfo
	Shell

	PublicURL, Code, Notice string
	Pending                 *handshake
	Peers                   map[string]*Peer
}

func (n *node) showFriends(w http.ResponseWriter, msg string, full bool) {
	n.mu.Lock()
	v := friendView{Shell: n.shell("好友"), PublicURL: n.cfg.PublicURL, Peers: maps.Clone(n.cfg.Peers), Notice: msg}
	v.Info = map[string]peerInfo{}
	for name, p := range v.Peers {
		inf := peerInfo{Policy: n.cfg.policy(name), Name: name, Dirs: n.cfg.Destinations, CanShare: p.grant != "", Titles: n.own.Titles, Status: "等待同步"}
		inf.PolicyKey = n.policyKey(name)
		inf.LibraryIDs = n.cfg.prefs.LibraryIDs
		inf.CanGrant = n.source != nil && len(n.cfg.prefs.Roots) > 0 && n.cfg.catalogReady()
		inf.Suspended = len(inf.FileLibraries) > 0 && (!inf.CanGrant || len(n.cfg.activeFileLibraries(inf.Policy)) == 0)
		if len(inf.FileLibraries) > 0 && !inf.Suspended {
			switch {
			case n.refreshCancel != nil:
				inf.FileStatus = "正在建立文件索引，完成后请对方点击「同步好友授权」。"
			case n.needsFileScan(inf.FileLibraries):
				inf.FileStatus = "部分库缺少文件索引。请检查选库和目录，重新保存授权以刷新索引。"
			default:
				inf.FileStatus = "文件索引已就绪，请对方在「本机待补」点击「同步好友授权」。"
			}
		}
		if msg := n.status[name]; msg != "" {
			inf.Status = msg
		} else if b, ok := n.peers[name]; ok {
			inf.Status = "片单更新于 " + b.Updated.Local().Format("01-02 15:04")
			if len(n.own.Titles) > 0 && !stale(n.own) && !stale(b) && n.status[n.cfg.Name] == "" {
				inf.Compared = true
				c := n.comparison(name)
				inf.Mine = c.Mine.Movies + c.Mine.TV + c.GapShows
				inf.Theirs = c.Theirs.Movies + c.Theirs.TV + c.TheirShows
			}
		}
		v.Info[name] = inf
	}
	if h := n.current(); h != nil {
		copy := *h
		v.Pending = &copy
		if h.Stage == "invite" {
			v.Code = v.PublicURL + "#" + n.cfg.alias() + "." + h.Invite
		}
	}
	n.mu.Unlock()
	tmpl := "friends"
	if full {
		tmpl = "friends.html"
	}
	render(w, tmpl, v)
}
func (n *node) friends(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	n.mu.Lock()
	h := n.current()
	unchanged := h != nil && state == h.ID+"-"+h.Stage
	msg := ""
	if old := n.pairing.receipt; h == nil && old != nil && state == old.ID+"-waiting" {
		if p := n.cfg.Peers[old.Name]; p != nil && p.grant == old.Grant {
			msg = n.pairedNotice()
		}
	}
	n.mu.Unlock()
	if unchanged {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	// Navigation also sends HX-Request. Only pairing polls need a fragment.
	n.showFriends(w, msg, state == "")
}

func (n *node) pairedNotice() string {
	if n.cfg.prefs.Minutes == 0 {
		return "配对成功，已保存好友。点击「同步好友」获取对方片单。"
	}
	return "配对成功，已保存好友，正在同步片单。"
}
func (n *node) friendAction(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	n.showFriends(w, n.act(r), false)
}
func (n *node) act(r *http.Request) string {
	action := r.PathValue("action")
	id := r.PostFormValue("id")
	n.mu.Lock()
	defer n.mu.Unlock()
	h := n.current()
	if action == "remove" {
		name := r.PostFormValue("name")
		p := n.cfg.Peers[name]
		if p == nil || p.URL != r.PostFormValue("url") {
			return "好友信息已变化"
		}
		if n.savePair(name, nil) != nil {
			return "保存失败，未解除配对"
		}
		return "已撤销本机授权并移除好友，请刷新首页"
	}
	if h == nil {
		if n.cfg.PublicURL == "" {
			return "请先在设置里填写本机外网地址。"
		}
		next := &handshake{ID: key(), Until: time.Now().Add(lifetime)}
		switch action {
		case "create":
			next.Stage = "invite"
			next.Invite = key()
		case "preview":
			origin, suffix, _ := strings.Cut(strings.TrimSpace(r.PostFormValue("code")), "#")
			name, token, _ := strings.Cut(suffix, ".")
			next.identity = identity{name, origin}
			if !validKey(token) || !slug.MatchString(name) || !validOrigin(origin) {
				return "请粘贴完整的邀请链接，保留 # 后的邀请码。"
			}
			if !n.available(next.identity) {
				return "这是本机的链接，或好友的名称、地址已存在。请核对邀请链接。"
			}
			next.Invite = token
			next.Stage = "preview"
		default:
			return "配对已结束或已过期"
		}
		n.pairing.active = next
		return ""
	}
	if h.ID != id || h.Stage == "sending" {
		return "配对状态已变化，请重新核对"
	}
	if action == "cancel" {
		n.pairing.active = nil
		return "已取消本机配对流程"
	}
	if action == "join" && h.Stage == "preview" {
		h.Challenge = key()
		h.Grant = key()
		h.Stage = "waiting"
		h.ID = key()
		token := h.Invite
		h.Invite = ""
		n.mu.Unlock()
		_, err := n.send(r.Context(), h.URL, "request", token, h.Challenge)
		n.mu.Lock()
		if err != nil && n.current() == h {
			return "申请未确认。若好友没有收到申请，请取消并请对方重新生成邀请链接。"
		}
		return ""
	}
	if action == "approve" && h.Stage == "review" {
		h.Stage = "sending"
		n.mu.Unlock()
		token, e := n.send(r.Context(), h.URL, "accept", h.Challenge, h.Grant)
		n.mu.Lock()
		if n.current() != h {
			return "配对已过期，请双方检查授权状态"
		}
		h.Stage = "review"
		if e != nil || !validKey(token) {
			return "未能连接好友。请确认双方都能通过 HTTPS 访问对方的 NovaEmby，再检查申请是否过期。"
		}
		if n.savePair(h.Name, &Peer{Endpoint: Endpoint{URL: h.URL, token: token}, grant: h.Grant}) != nil {
			return "对方已确认，本机保存失败，请检查 data 目录后重试"
		}
		n.pairing.active = nil
		return n.pairedNotice()
	}
	return "请重新核对配对状态"
}

// NovaEmby removes Authorization on the way to plugins. Send only a
// directional peer token, and only to the explicitly paired endpoint.
func setPeerToken(r *http.Request, token string) {
	if strings.HasPrefix(r.URL.Path, meshPath+"/v1/") {
		r.Header.Set("X-NovaMesh-Token", token)
		return
	}
	r.Header.Set("Authorization", "Bearer "+token)
}
