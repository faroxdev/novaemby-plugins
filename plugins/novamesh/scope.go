package main

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
)

// Native calls are available only inside the plugin. An empty selection must
// never reach the SDK, where an empty LibraryIDs filter means every library.
type nativeCatalog interface {
	reader([]string, []string) catalogBrowse
	checkTitle(context.Context, []string, string, bool) error
}

func (c *Config) catalogReady() bool {
	return c.hostID != "" && c.prefs.ServerID == c.hostID && len(c.prefs.LibraryIDs) > 0
}

func (n *node) catalogReaders(scheduled bool) (catalogBrowse, catalogBrowse) {
	if !n.cfg.catalogReady() || n.hostCatalog == nil {
		return nil, nil
	}
	var fileIDs []string
	if n.source != nil {
		for name := range n.cfg.Peers {
			fileIDs = append(fileIDs, n.cfg.activeFileLibraries(n.cfg.policy(name))...)
		}
		slices.Sort(fileIDs)
		fileIDs = slices.Compact(fileIDs)
	}
	titles := n.hostCatalog.reader(n.cfg.prefs.LibraryIDs, fileIDs)
	if n.cfg.prefs.IndexEpisodes {
		if host, ok := n.hostCatalog.(sdkCatalog); ok && n.cfg.prefs.CacheEpisodes && len(fileIDs) == 0 {
			reuse := scheduled && !n.missed.Load() && n.own.episodeError == "" && !stale(n.own)
			return titles, host.readerWithMemo(n.cfg.prefs.LibraryIDs, nil, episodePass{&n.memo, reuse})
		}
		if len(fileIDs) > 0 {
			n.memo.invalidate("")
		}
		return titles, titles
	}
	// File sharing needs the series association, even without episode comparison.
	if len(fileIDs) > 0 {
		return titles, n.hostCatalog.reader(fileIDs, fileIDs)
	}
	return titles, nil
}

func (c *Config) selectionKey() string {
	return fingerprint([]any{c.hostID, c.prefs.ServerID, c.prefs.LibraryIDs})
}

// Commit the scope and revoked permissions together. Re-selecting a title
// from another library must not silently reactivate its old file grants.
func (n *node) selectLibraries(f url.Values) error {
	if !n.copying.TryLock() {
		return errors.New("正在接收文件或更改连接，请稍后重试")
	}
	defer n.copying.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	c := &n.cfg
	if c.hostID == "" || n.hostCatalog == nil {
		return errors.New("宿主未提供可用的媒体目录，请检查插件安装和版本")
	}
	if f.Get("selection") != c.selectionKey() {
		return errors.New("共享范围已变化，请刷新后重新选择")
	}
	var ids []string
	if !f.Has("stop") {
		ids = append(ids, f["library"]...)
		ids = append(ids, strings.Fields(strings.ReplaceAll(f.Get("extra"), ",", " "))...)
		slices.Sort(ids)
		ids = slices.Compact(ids)
		if len(ids) == 0 {
			return errors.New("请先勾选媒体库，或选择停止共享")
		}
		for _, id := range ids {
			if !hostObjectID.MatchString(id) || id == "0" {
				return errors.New("请核对媒体库 ID")
			}
		}
	}
	v := c.prefs
	if v.ServerID == c.hostID && slices.Equal(v.LibraryIDs, ids) {
		if len(ids) != 0 {
			n.startRefreshLocked()
		}
		return nil
	}
	v.ServerID, v.LibraryIDs = c.hostID, ids
	v.Policies = map[string]Policy{}
	for name, peer := range c.Peers {
		old := c.policy(name)
		v.Policies[policyID(name, peer)] = Policy{Movie: old.Movie, TV: old.TV, ReceiveSubtitles: old.ReceiveSubtitles, Restricted: old.Restricted, CatalogLibraries: slices.DeleteFunc(slices.Clone(old.CatalogLibraries), func(id string) bool { return !slices.Contains(ids, id) })}
	}
	if err := c.saveProfile(v); err != nil {
		return err
	}
	n.resetCatalog()
	return nil
}

// Called with n.mu held after changing the selected libraries or indexing mode.
func (n *node) resetCatalog() {
	n.memo.invalidate("")
	n.novaVersion++
	if n.refreshCancel != nil {
		n.refreshCancel()
		n.refreshCancel = nil
	}
	n.own = Library{}
	clear(n.matches)
	clear(n.arrivals)
	n.missed.Store(false)
	if n.catalog.db != nil {
		_ = n.catalog.drop(localSource)
	}
	delete(n.status, n.cfg.Name)
	n.changes = changes{}
	n.progress = scanProgress{}
	if n.cfg.catalogReady() {
		n.startRefreshLocked()
	}
}
