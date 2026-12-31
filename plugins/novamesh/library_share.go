package main

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
)

// A TMDB ID may occur in several libraries or have several versions. Keep the
// membership of each individual file in the local snapshot, never on the wire.
type mediaFile struct {
	LibraryID, Path string
}

// Changes to the source server, allowed roots or mappings suspend existing
// grants. A profile loaded before the drive is initialized stays usable.
func (c *Config) fileScope() string {
	// A replacement key can expose a different folder as /. Bind the grant
	// to this credential, persisting only the combined fingerprint.
	return fingerprint([]any{c.CD2Read.URL, c.CD2Read.token, c.prefs.Roots, c.prefs.Rules})
}
func (c *Config) activeFileLibraries(p Policy) []string {
	if len(p.FileLibraries) == 0 || !c.catalogReady() || p.FileScope != c.fileScope() {
		return nil
	}
	return p.FileLibraries
}

// A stale tab must not re-enable permissions after changing the selection,
// unpairing, or saving the same friend's preferences in another window.
func (n *node) policyKey(name string) string {
	c := &n.cfg
	p := c.Peers[name]
	if p == nil {
		return ""
	}
	return fingerprint([]any{policyID(name, p), n.novaVersion, n.receiverVersion, c.selectionKey(), c.fileScope(), c.policy(name)})
}

// Caller holds n.mu.
func (n *node) saveFriendPolicy(name string, f url.Values) error {
	c := &n.cfg
	if !secureEqual(f.Get("policyKey"), n.policyKey(name)) {
		return errors.New("好友、媒体库或权限已变化，请刷新好友页后重试")
	}
	p := c.policy(name)
	prev := c.activeFileLibraries(p)
	selected := slices.Clone(f["fileLibrary"])
	slices.Sort(selected)
	selected = slices.Compact(selected)
	if len(selected) > 0 && (!c.catalogReady() || n.source == nil || len(c.prefs.Roots) == 0 || c.Peers[name].grant == "") {
		return errors.New("请先选择媒体库，并设置 CD2 只读连接和分享目录")
	}
	if f.Has("visibility") {
		p.Restricted = f.Get("visibility") == "selected"
		if !p.Restricted && f.Get("visibility") != "all" {
			return invalid
		}
		p.CatalogLibraries = nil
		if p.Restricted {
			p.CatalogLibraries = slices.Clone(f["catalogLibrary"])
			slices.Sort(p.CatalogLibraries)
			p.CatalogLibraries = slices.Compact(p.CatalogLibraries)
		}
	}
	p.Movie = f.Get("movie")
	p.TV = f.Get("tv")
	p.ShareSubtitles = f.Get("shareSubtitles") == "on" && c.Peers[name].grant != ""
	p.ReceiveSubtitles = f.Get("receiveSubtitles") == "on" && c.Peers[name].URL != ""
	p.ExtendedVerification = f.Get("extendedVerification") == "on" && c.Peers[name].grant != ""
	p.Episodes = f.Has("episodes")
	p.Posters = f.Has("posters")
	p.FileLibraries = selected
	p.FileScope = ""
	if len(selected) > 0 {
		p.FileScope = c.fileScope()
	}
	if err := c.setPolicy(name, p); err != nil {
		return err
	}
	added := slices.ContainsFunc(selected, func(id string) bool { return !slices.Contains(prev, id) })
	// A crash can leave the grant saved but its scan unfinished. Saving
	// the same selection should repair that index, even in manual mode.
	needParts := p.Restricted && len(p.CatalogLibraries) > 0 && len(c.prefs.LibraryIDs) > 1 && len(n.own.parts) == 0
	if added || n.refreshCancel == nil && (n.needsFileScan(selected) || needParts) {
		// Start an inventory pass for new libraries without discarding the last
		// complete title snapshot. An older in-flight scan cannot replace this one.
		if n.refreshCancel != nil {
			n.novaVersion++
			n.refreshCancel()
			n.refreshCancel = nil
		}
		n.startRefreshLocked()
	}
	return nil
}

type fileAccess struct {
	profile   Profile
	libraries []string
}

func (c *Config) access(p Policy) fileAccess {
	return fileAccess{c.prefs, c.activeFileLibraries(p)}
}

func (n *node) needsFileScan(libraries []string) bool {
	if len(libraries) == 0 {
		return false
	}
	if n.own.episodeError != "" || n.status[n.cfg.Name] != "" {
		return true
	}
	missing := make(map[string]bool, len(libraries))
	for _, id := range libraries {
		missing[id] = true
	}
	for _, dirs := range n.own.fileDirs {
		for _, d := range dirs {
			delete(missing, d.library)
		}
		if len(missing) == 0 {
			return false
		}
	}
	return true
}

func (f mediaFile) location() mediaDir {
	return mediaDir{f.LibraryID, path.Dir(f.Path), strings.EqualFold(path.Ext(f.Path), ".strm")}
}

func (a fileAccess) implicitSTRM(d mediaDir) bool {
	if !d.strm || len(a.profile.Roots) == 0 {
		return false
	}
	for _, rule := range a.profile.Rules {
		if rule.From == d.dir || strings.HasPrefix(d.dir, rule.From+"/") {
			return false
		}
	}
	return true
}

func (a fileAccess) candidate(d mediaDir) bool {
	return slices.Contains(a.libraries, d.library) && slices.Contains(a.profile.LibraryIDs, d.library) &&
		(mapDir(a.profile, d.dir) != "" || a.implicitSTRM(d))
}

// Catalog and dashboard checks never list a drive or open STRM files.
func (a fileAccess) offers(dirs []mediaDir) bool {
	return len(a.libraries) > 0 && slices.ContainsFunc(dirs, a.candidate)
}

// Open only the catalog's exact local STRM. An explicit mapping always wins.
// Without one, accept only the complete target path inside a shared CD2 root.
// Never request the URL, guess a prefix or search by filename.
func (a fileAccess) resolve(f mediaFile) (string, string) {
	loc := f.location()
	dir := mapDir(a.profile, loc.dir)
	if !loc.strm {
		if dir == "" || !allows(a.profile.Videos(), f.Path) {
			return "", ""
		}
		return dir, path.Base(f.Path)
	}
	root, err := os.OpenRoot(loc.dir)
	if err != nil {
		return "", ""
	}
	defer root.Close()
	target := readStreamPath(root, path.Base(f.Path), a.profile.Videos())
	if target == "" {
		return "", ""
	}
	if dir != "" && targetMatches(a.profile, loc.dir, target, dir) {
		return dir, path.Base(target)
	}
	if a.implicitSTRM(loc) && under(a.profile.Roots, path.Dir(target)) {
		return path.Dir(target), path.Base(target)
	}
	return "", ""
}

var errNoManifest = errors.New("未找到匹配的文件清单")

var librarySlots = make(chan struct{}, 4)

func (a fileAccess) manifest(ctx context.Context, d DirectoryReader, files []mediaFile) ([]Video, error) {
	return a.locate(ctx, d, files, nil)
}

func (a fileAccess) locate(ctx context.Context, d DirectoryReader, files []mediaFile, locations map[Video]string) ([]Video, error) {
	select {
	case librarySlots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-librarySlots }()
	groups := map[string]map[string]bool{}
	count := 0
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !a.candidate(f.location()) {
			continue
		}
		count++
		if count > 500 {
			return nil, invalid
		}
		dir, name := a.resolve(f)
		if name == "" {
			continue
		}
		if groups[dir] == nil {
			if len(groups) >= 100 {
				return nil, invalid
			}
			groups[dir] = map[string]bool{}
		}
		groups[dir][name] = true
	}
	var out []Video
	for dir, names := range groups {
		entries, err := d.List(ctx, dir)
		if err != nil {
			return nil, err
		}
		for _, x := range entries {
			if x == nil || !names[x.Name] || x.Forbidden || x.Directory || x.FileType != 1 || x.Full != "" && x.Full != path.Join(dir, x.Name) {
				continue
			}
			v := Video{x.Name, x.Size, strings.ToUpper(x.Hashes[2])}
			if validateFormats([]Video{v}, a.profile.Videos()) == nil {
				out = append(out, v)
				if locations != nil {
					locations[v] = path.Join(dir, v.Name)
				}
			}
		}
	}
	if validateFormats(out, a.profile.Videos()) != nil {
		return nil, errNoManifest
	}
	return out, nil
}
