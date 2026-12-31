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

func (l *Library) addFiles(id string, item catalogItem) {
	if !item.IndexFiles || item.LibraryID == "" {
		return
	}
	add := func(name string) {
		name = strings.ReplaceAll(name, "\\", "/")
		if !browseDir(name) || (!videoExt.MatchString(name) && !strings.EqualFold(path.Ext(name), ".strm")) {
			return
		}
		f := mediaFile{item.LibraryID, name}
		if !slices.Contains(l.files[id], f) {
			l.files[id] = append(l.files[id], f)
		}
	}
	add(item.Path)
	for _, v := range item.Versions {
		add(v)
	}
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
	p.Movie = f.Get("movie")
	p.TV = f.Get("tv")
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
	if slices.ContainsFunc(selected, func(id string) bool { return !slices.Contains(prev, id) }) {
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

func (a fileAccess) directory(f mediaFile) string {
	if !slices.Contains(a.libraries, f.LibraryID) || !slices.Contains(a.profile.LibraryIDs, f.LibraryID) {
		return ""
	}
	return mapDir(a.profile, path.Dir(f.Path))
}

// Catalog and dashboard checks never list a drive or open STRM files.
func (a fileAccess) offers(files []mediaFile) bool {
	return len(a.libraries) > 0 && slices.ContainsFunc(files, func(f mediaFile) bool { return a.directory(f) != "" })
}

// Resolve only the exact STRM belonging to the catalog entry. Never fetch its
// URL or guess from other files that happen to be in the same folder.
func (a fileAccess) filename(f mediaFile, dir string) string {
	if videoExt.MatchString(f.Path) {
		return path.Base(f.Path)
	}
	if !strings.EqualFold(path.Ext(f.Path), ".strm") {
		return ""
	}
	root, err := os.OpenRoot(path.Dir(f.Path))
	if err != nil {
		return ""
	}
	defer root.Close()
	target := readSTRM(root, path.Base(f.Path))
	if target == "" || !targetMatches(a.profile, path.Dir(f.Path), target, dir) {
		return ""
	}
	return path.Base(target)
}

var librarySlots = make(chan struct{}, 4)

func (a fileAccess) manifest(ctx context.Context, d DirectoryReader, files []mediaFile) ([]Video, error) {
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
		dir := a.directory(f)
		if dir == "" {
			continue
		}
		count++
		if count > 500 {
			return nil, invalid
		}
		name := a.filename(f, dir)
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
			if validate([]Video{v}) == nil {
				out = append(out, v)
			}
		}
	}
	return out, validate(out)
}
