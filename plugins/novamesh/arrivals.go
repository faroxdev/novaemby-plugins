package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

// Local confirmations are separate from the published catalog. They never
// extend its lifetime or grant a peer access to new files, paths or metadata.
type itemEvent struct {
	library, item string
	removed       bool
}
type receipt struct {
	itemEvent
	title, series string
	episode       int
}

// The host event handler must never wait for an SDK call or hold an event body.
func (a *meshApp) queueItem(e itemEvent) {
	if !hostObjectID.MatchString(e.item) || e.item == "0" || e.item == "null" {
		a.n.memo.invalidate("")
		return
	}
	a.n.memo.invalidate(e.item)
	select {
	case a.items <- e:
	default:
		a.n.missed.Store(true)
	}
}

func (a *meshApp) itemChange(ev sdk.Event, library string) bool {
	switch ev.Name {
	case "metadata.item_ready":
		var x struct {
			ItemID json.RawMessage
			Type   string
		}
		if ev.Decode(&x) == nil && (x.Type == "" || x.Type == "Movie" || x.Type == "Series" || x.Type == "Episode") {
			a.queueItem(itemEvent{library, rawID(x.ItemID), false})
		}
	case "library.items_deleted":
		var x struct {
			Items []struct{ ID json.RawMessage }
		}
		if ev.Decode(&x) == nil {
			for _, it := range x.Items {
				a.queueItem(itemEvent{library, rawID(it.ID), true})
			}
		}
		// The underlying snapshot can also contain deleted items.
		return false
	case "library.versions_changed":
		var x struct {
			Changes []struct{ ItemID json.RawMessage }
		}
		if ev.Decode(&x) != nil || len(x.Changes) == 0 {
			return false
		}
		for _, it := range x.Changes {
			a.queueItem(itemEvent{library, rawID(it.ItemID), false})
		}
	case "library.scan_finished":
		// A completed scan normally repeats the individual item_ready events.
		var x struct{ Removed int }
		return ev.Decode(&x) == nil && x.Removed == 0
	default:
		return false
	}
	return true
}

func (a *meshApp) watchItems() {
	ctx := a.n.lifetime()
	for {
		var first itemEvent
		select {
		case <-ctx.Done():
			return
		case first = <-a.items:
		}
		// Coalesce bursts by host item, retaining the latest action per item.
		group := map[[2]string]itemEvent{{first.library, first.item}: first}
		timer := time.NewTimer(350 * time.Millisecond)
	collect:
		for len(group) < 128 {
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case e := <-a.items:
				group[[2]string{e.library, e.item}] = e
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		for {
			if a.applyItems(ctx, group) {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

// Confirm the item in the selected library. For an episode, the series TMDB
// ID, not the individual episode's provider ID, identifies the work.
func (c sdkCatalog) confirmItem(ctx context.Context, e itemEvent, series map[string]*sdk.Item) (receipt, error) {
	r := receipt{itemEvent: e}
	if e.removed {
		return r, nil
	}
	it, err := c.host.Item(ctx, e.item)
	if err != nil {
		return r, err
	}
	if it == nil || it.ID != e.item || it.LibraryID != e.library {
		return r, errNativeScope
	}
	if it.Type == "Episode" {
		if !hostObjectID.MatchString(it.SeriesID) || it.SeriesID == "0" || it.SeasonNumber == nil || it.EpisodeNumber == nil {
			return r, nil
		}
		s, k := *it.SeasonNumber, *it.EpisodeNumber
		if s < 1 || s > 9999 || k < 1 || k > 999 || it.EpisodeNumberEnd != nil && *it.EpisodeNumberEnd != 0 && *it.EpisodeNumberEnd != k || ambiguousEpisode(path.Base(strings.ReplaceAll(it.Path, "\\", "/"))) {
			return r, nil
		}
		r.episode, r.series = s*1000+k, it.SeriesID
		it = series[r.series]
		if it == nil {
			it, err = c.host.Item(ctx, r.series)
			if err != nil {
				return r, err
			}
			series[r.series] = it
		}
		if it == nil || it.ID != r.series || it.Type != "Series" || it.LibraryID != e.library {
			return r, errNativeScope
		}
	}
	if it.Type != "Series" && it.Type != "Movie" {
		return r, nil
	}
	for key, value := range it.ProviderIDs {
		if strings.EqualFold(key, "tmdb") {
			id := "movie/" + value
			if it.Type == "Series" {
				id = "tv/" + value
			}
			if validID.MatchString(id) {
				r.title = id
			}
			break
		}
	}
	return r, nil
}

// Return false only when the full scan owns the snapshot. Replay this small
// group after it publishes, so an event racing the last page isn't lost.
func (a *meshApp) applyItems(ctx context.Context, group map[[2]string]itemEvent) bool {
	n := a.n
	n.mu.RLock()
	busy := n.refreshCancel != nil
	c, ok := n.hostCatalog.(sdkCatalog)
	ready := n.cfg.catalogReady() && len(n.own.Titles) > 0 && n.catalog.db != nil
	binding, ids, episodes := n.binding(localSource), n.cfg.prefs.LibraryIDs, n.cfg.prefs.IndexEpisodes
	stamp := n.own.Updated
	n.mu.RUnlock()
	if busy {
		return false
	}
	if !ready || !ok {
		return true
	}
	series := map[string]*sdk.Item{}
	var rows []receipt
	for _, e := range group {
		if !slices.Contains(ids, e.library) {
			continue
		}
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		r, err := c.confirmItem(call, e, series)
		cancel()
		if ctx.Err() != nil {
			return true
		}
		if err != nil {
			if !errors.Is(err, sdk.ErrNotFound) {
				a.n.missed.Store(true)
			}
			continue
		}
		if !episodes {
			r.episode = 0
		}
		// An explicit metadata correction can also remove a previous match.
		rows = append(rows, r)
	}
	if len(rows) == 0 {
		return true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.binding(localSource) != binding {
		return true
	}
	if n.refreshCancel != nil || n.own.Updated != stamp {
		return false
	}
	if err := n.recordItems(rows); err != nil {
		a.n.missed.Store(true)
	}
	return true
}

// Each changed row is indexed by local object ID for removal, and by title
// for a small per-title lookup. A full snapshot replacement cascades deletes.
func (n *node) recordItems(rows []receipt) error {
	tx, err := n.catalog.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	affected := map[string]bool{}
	for _, r := range rows {
		if r.removed {
			deleted, err := tx.Query("DELETE FROM local_receipts WHERE library=? AND (item=? OR series=?) RETURNING title", r.library, r.item, r.item)
			if err != nil {
				return err
			}
			for deleted.Next() {
				var id string
				if err = deleted.Scan(&id); err != nil {
					deleted.Close()
					return err
				}
				affected[id] = true
			}
			deleted.Close()
			if err = deleted.Err(); err != nil {
				return err
			}
			continue
		}
		// An item may be re-identified without a deletion event. Retire the
		// old overlay even if the new title is already in the full snapshot.
		var old string
		err := tx.QueryRow("DELETE FROM local_receipts WHERE library=? AND item=? AND (series<>? OR title<>? OR episode<>?) RETURNING title", r.library, r.item, r.series, r.title, r.episode).Scan(&old)
		if err == nil {
			affected[old] = true
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if r.title == "" {
			continue
		}
		if n.own.Titles[r.title].ID != "" && (r.episode == 0 || slices.Contains(n.own.Episodes[r.title], r.episode)) {
			continue
		}
		result, err := tx.Exec("INSERT OR IGNORE INTO local_receipts(source,library,item,series,title,episode) VALUES (?,?,?,?,?,?)", localSource, r.library, r.item, r.series, r.title, r.episode)
		if err != nil {
			return err
		}
		if changed, _ := result.RowsAffected(); changed > 0 {
			affected[r.title] = true
		}
	}
	if len(affected) == 0 {
		return nil
	}
	updates := map[string][]int{}
	for id := range affected {
		if err := readReceipts(tx, updates, " WHERE title=?", id); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	for id := range affected {
		if nums, ok := updates[id]; ok {
			n.arrivals[id] = nums
		} else {
			delete(n.arrivals, id)
		}
	}
	n.arrivalVersion++
	n.tasks.reconcileArrivals(n.own, n.cfg.prefs.IndexEpisodes, n.arrivals)
	return nil
}

func readReceipts(q catalogQuery, dest map[string][]int, where string, args ...any) error {
	rows, err := q.Query("SELECT DISTINCT title,episode FROM local_receipts"+where+" ORDER BY title,episode", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var ep int
		if err = rows.Scan(&id, &ep); err != nil {
			return err
		}
		if ep != 0 {
			dest[id] = append(dest[id], ep)
		} else {
			dest[id] = nil
		}
	}
	return rows.Err()
}

func mergeEpisodes(old, added []int) []int {
	if len(added) == 0 {
		return old
	}
	if len(old) == 0 {
		return added
	}
	all := slices.Concat(old, added)
	slices.Sort(all)
	return slices.Compact(all)
}

// Only overlay incoming differences. Do not clone a large peer gap map,
// or expose unindexed titles on the outgoing share page.
func (n *node) applyArrivals(m pairResult, peer Library) pairResult {
	for id, extra := range n.arrivals {
		old, ok := m.Need[id]
		if !ok {
			continue
		}
		if len(old) == 0 {
			if strings.HasPrefix(id, "tv/") {
				m.Mine.TV--
			} else {
				m.Mine.Movies--
			}
			m.Common.add(id)
			m.Local.add(id)
		} else {
			m.GapShows--
			m.GapEpisodes -= len(old)
		}
		have := mergeEpisodes(n.own.Episodes[id], extra)
		more := peer.Episodes[id]
		if len(n.own.Episodes[id]) == 0 && len(have) > 0 && len(more) > 0 {
			m.Comparable++
			m.Episodes = true
		}
		missing := diffEpisodes(have, more)
		if len(missing) > 0 {
			m.GapShows++
			m.GapEpisodes += len(missing)
		}
		if m.resolved == nil {
			m.resolved = map[string][]int{}
		}
		m.resolved[id] = missing
	}
	return m
}
