package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

type Mapping struct{ From, To string }
type Share struct {
	Dirs            []string
	Digest, Quality string
}
type Policy struct {
	ShareSubtitles, ReceiveSubtitles bool     `json:",omitempty"`
	ExtendedVerification             bool     `json:",omitempty"`
	Restricted                       bool     `json:",omitempty"`
	CatalogLibraries                 []string `json:",omitempty"`
	Shares                           map[string]Share
	FileLibraries                    []string `json:",omitempty"`
	FileScope                        string   `json:",omitempty"`
	Revision                         string   `json:",omitempty"`
	Episodes, Posters                bool
	Movie, TV                        string
}
type Profile struct {
	VideoFormats, SubtitleFormats string
	Watches                       map[string]Subscription `json:",omitempty"`
	Rule                          VersionRule
	Hidden                        map[string]string `json:",omitempty"`
	ServerID                      string            `json:",omitempty"`
	LibraryIDs                    []string          `json:",omitempty"`
	IndexEpisodes                 bool
	CacheEpisodes                 bool
	Alias, PublicURL              string
	Dirs                          map[string]string
	Roots                         []string
	Rules                         []Mapping
	Movie, TV                     string
	Minutes                       int
	Policies                      map[string]Policy
}

func (Profile) DirectoryPrompt() string { return "接收时再选" }

func (c *Config) profilePath() string {
	return filepath.Join(c.dataDir, c.Name+".profile.json")
}
func (c *Config) loadProfile() error {
	v := Profile{Alias: c.Name, PublicURL: c.PublicURL, Dirs: c.Destinations}
	b, e := os.ReadFile(c.profilePath())
	if e == nil {
		v.Dirs = nil
		if json.Unmarshal(b, &v) != nil {
			return invalid
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	if v.VideoFormats == "" {
		v.VideoFormats = defaultVideoFormats
	}
	if v.SubtitleFormats == "" {
		v.SubtitleFormats = defaultSubtitleFormats
	}
	c.activePolicies(&v)
	if err := c.checkProfile(v); err != nil {
		return err
	}
	c.prefs = v
	c.PublicURL = v.PublicURL
	c.Destinations = v.Dirs
	return nil
}
func (c *Config) checkProfile(p Profile) error {
	for _, formats := range []string{p.Videos(), p.Subtitles()} {
		if normalized, err := normalizeFormats(formats); err != nil || normalized != formats {
			return errors.New("扩展名配置无效，请检查文件目录设置")
		}
	}
	for _, ext := range strings.Fields(p.Subtitles()) {
		if allows(p.Videos()+" "+defaultVideoFormats+" iso rm rmvb wmv flv mpg mpeg", "x."+ext) {
			return errors.New("视频扩展名不能用于字幕分享")
		}
	}
	if !slug.MatchString(p.Alias) {
		return errors.New("主机名限 1–40 个英文字母、数字、短横线或下划线")
	}
	if !c.validPublicURL(p.PublicURL) {
		return errors.New("本机外网地址请填写 https:// 开头的域名和可选端口，去掉 /web 等页面路径")
	}
	if !slices.Contains([]int{0, 15, 30, 60, 180}, p.Minutes) {
		return invalid
	}
	for name, dir := range p.Dirs {
		if name == "" || len(name) > 100 || !browseDir(dir) {
			return errors.New("请填写接收目录名称，并选择 CD2 中的具体文件夹")
		}
	}
	for _, label := range []string{p.Movie, p.TV} {
		if label != "" && p.Dirs[label] == "" {
			return errors.New("请重新选择电影和剧集的默认接收目录")
		}
	}
	for _, root := range p.Roots {
		if !browseDir(root) {
			return errors.New("请选择有效的 CD2 分享目录")
		}
	}
	seen := map[string]bool{}
	for _, r := range p.Rules {
		if !browseDir(r.From) || r.From == "/" {
			return errors.New("请填写 NovaEmby 中的完整目录，例如 /media/电影")
		}
		if seen[r.From] {
			return errors.New("同一个 NovaEmby 目录只能填写一次")
		}
		if !under(p.Roots, r.To) {
			return errors.New("请选择对应的 CD2 目录，必须在上方的分享目录内")
		}
		seen[r.From] = true
	}
	for _, policy := range p.Policies {
		for _, id := range policy.CatalogLibraries {
			if !slices.Contains(p.LibraryIDs, id) {
				return errors.New("可见范围只能选择本机已选库")
			}
		}
		for _, id := range policy.FileLibraries {
			if !policy.Visible(id) {
				return errors.New("请先取消不可见媒体库的文件授权")
			}
			if !hostObjectID.MatchString(id) || id == "0" || !slices.Contains(p.LibraryIDs, id) {
				return errors.New("只能授权已选的媒体库，请刷新好友页")
			}
		}
		for _, label := range []string{policy.Movie, policy.TV} {
			if label != "" && p.Dirs[label] == "" {
				return errors.New("请为好友选择已保存的接收目录")
			}
		}
		for _, s := range policy.Shares {
			if s.Digest != "" {
				for _, dir := range s.Dirs {
					if !under(p.Roots, dir) {
						return errors.New("请先在「好友」页撤销该目录下的作品授权，再移除分享目录")
					}
				}
			}
		}
	}
	return nil
}
func browseDir(dir string) bool {
	return len(dir) <= 2048 && strings.HasPrefix(dir, "/") && path.Clean(dir) == dir && !strings.ContainsAny(dir, "\\\x00\r\n")
}
func under(roots []string, dir string) bool {
	if !browseDir(dir) {
		return false
	}
	for _, root := range roots {
		if root == "/" || root == dir || strings.HasPrefix(dir, root+"/") {
			return true
		}
	}
	return false
}
func fingerprint(v any) string { b, _ := json.Marshal(v); return fmt.Sprintf("%x", sha256.Sum256(b)) }
func policyID(name string, p *Peer) string {
	return fingerprint([]string{name, p.URL, p.grant, p.token})
}
func (c *Config) policy(name string) Policy {
	p := c.Peers[name]
	if p == nil {
		return Policy{}
	}
	if v, ok := c.prefs.Policies[policyID(name, p)]; ok {
		return v
	}
	return Policy{Shares: map[string]Share{}}
}

// A removed pairing must not retain access or block edits to the allowed roots.
func (c *Config) activePolicies(v *Profile) {
	policies := map[string]Policy{}
	for name, p := range c.Peers {
		k := policyID(name, p)
		if x, ok := v.Policies[k]; ok {
			policies[k] = x
		}
	}
	v.Policies = policies
}
func (c *Config) saveProfile(v Profile) error {
	c.activePolicies(&v)
	if e := c.checkProfile(v); e != nil {
		return e
	}
	if e := atomicJSON(c.profilePath(), v); e != nil {
		return errors.New("保存失败，请检查 data 目录权限")
	}
	c.prefs = v
	c.Destinations = v.Dirs
	c.PublicURL = v.PublicURL
	return nil
}
func (c *Config) setPolicy(name string, v Policy) error {
	p := c.Peers[name]
	if p == nil {
		return invalid
	}
	cfg := c.prefs
	cfg.Policies = maps.Clone(cfg.Policies)
	if cfg.Policies == nil {
		cfg.Policies = map[string]Policy{}
	}
	v.Revision = key()
	cfg.Policies[policyID(name, p)] = v
	return c.saveProfile(cfg)
}
func (c *Config) alias() string {
	if c.prefs.Alias != "" {
		return c.prefs.Alias
	}
	return c.Name
}

// Caller holds n.mu. Both first-run setup and later edits use the same
// validation. The external address is never inferred from a peer.
func (n *node) editIdentity(v *Profile, alias, address string) error {
	v.Alias = strings.TrimSpace(alias)
	v.PublicURL = strings.TrimSuffix(strings.TrimSpace(address), "/")
	if v.PublicURL == "" {
		return errors.New("请填写本机外网地址")
	}
	if !strings.HasSuffix(v.PublicURL, meshPath) {
		v.PublicURL += meshPath
	}
	if n.current() != nil && (v.Alias != n.cfg.alias() || v.PublicURL != n.cfg.PublicURL) {
		return errors.New("请先完成或取消当前配对")
	}
	for name, p := range n.cfg.Peers {
		if name == v.Alias || v.PublicURL != "" && strings.EqualFold(p.URL, v.PublicURL) {
			return errors.New("主机名或本机外网地址与已有好友重复，请换一个")
		}
	}
	return nil
}

func (n *node) profileSave(r *http.Request) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	v := n.cfg.prefs
	f := r.PostForm
	if f.Get("section") == "identity" {
		if err := n.editIdentity(&v, f.Get("alias"), f.Get("public")); err != nil {
			return err
		}
		v.IndexEpisodes = f.Has("indexEpisodes")
		v.CacheEpisodes = f.Has("cacheEpisodes")
		if !v.CacheEpisodes {
			n.memo.invalidate("")
		}
		v.Minutes = -1
		fmt.Sscan(f.Get("minutes"), &v.Minutes)
	} else if f.Get("section") == "storage" {
		if f.Has("videoFormats") || f.Has("subtitleFormats") {
			var err error
			if v.VideoFormats, err = normalizeFormats(f.Get("videoFormats")); err != nil {
				return err
			}
			if v.SubtitleFormats, err = normalizeFormats(f.Get("subtitleFormats")); err != nil {
				return err
			}

		}
		v.Roots = nil
		v.Rules = nil
		v.Dirs = map[string]string{}
		if len(f["label"]) != len(f["dir"]) || len(f["from"]) != len(f["to"]) {
			return invalid
		}
		for i, label := range f["label"] {
			label = strings.TrimSpace(label)
			dir := strings.TrimSpace(f["dir"][i])
			if label == "" && dir == "" {
				continue
			}
			if _, ok := v.Dirs[label]; ok {
				return errors.New("接收目录名称不能重复")
			}
			v.Dirs[label] = dir
		}
		v.Movie = f.Get("movie")
		v.TV = f.Get("tv")
		for k := range n.cfg.Peers {
			pref := n.cfg.policy(k)
			for _, label := range []string{pref.Movie, pref.TV} {
				if label != "" && v.Dirs[label] == "" {
					return fmt.Errorf("请先在「好友」页更改 %s 的默认接收目录", k)
				}
			}
		}
		for _, root := range f["root"] {
			if root = strings.TrimSpace(root); root != "" {
				v.Roots = append(v.Roots, root)
			}
		}
		for i, from := range f["from"] {
			from = strings.TrimSpace(from)
			to := strings.TrimSpace(f["to"][i])
			if from == "" && to == "" {
				continue
			}
			v.Rules = append(v.Rules, Mapping{from, to})
		}
	} else {
		return invalid
	}
	formatsChanged := v.VideoFormats != n.cfg.prefs.VideoFormats
	changedMode := v.IndexEpisodes != n.cfg.prefs.IndexEpisodes || formatsChanged
	if e := n.cfg.saveProfile(v); e != nil {
		return e
	}
	if formatsChanged {
		for name := range n.peers {
			_ = n.catalog.drop(name)
		}
		clear(n.peers)
	}
	if changedMode && n.cfg.catalogReady() {
		n.resetCatalog()
	}
	return nil
}
func (c *Config) usedKey(token string) bool {
	if token == c.CD2Read.token || token == c.CD2Write.token {
		return true
	}
	for _, p := range c.Peers {
		if token == p.grant || token == p.token {
			return true
		}
	}
	return false
}
func (n *node) directories(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	dir := q.Get("dir")
	n.mu.RLock()
	var d DirectoryReader
	switch q.Get("role") {
	case "read":
		d = n.source
	case "write":
		d = n.receiver
	}
	n.mu.RUnlock()
	if d == nil || !browseDir(dir) {
		http.Error(w, "请先保存对应的 CD2 密钥，并检查目录", 400)
		return
	}
	entries, e := d.List(r.Context(), dir)
	if e != nil {
		http.Error(w, e.Error(), 502)
		return
	}
	out := []string{}
	for _, x := range entries {
		if (x.Directory || x.FileType == 0) && !x.Forbidden && x.Name != "" && path.Base(x.Name) == x.Name && x.Name != "." && x.Name != ".." && browseDir(path.Join(dir, x.Name)) {
			out = append(out, x.Name)
		}
	}
	slices.Sort(out)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
