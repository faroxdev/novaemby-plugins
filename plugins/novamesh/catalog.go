package main

import (
	"database/sql"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const localSource = "@local"

type catalogStore struct{ db *sql.DB }
type pairResult struct {
	Comparison
	Need, Give map[string][]int
	resolved   map[string][]int
}

const schema = `
 PRAGMA journal_mode=WAL;
 PRAGMA foreign_keys=ON;
 PRAGMA busy_timeout=5000;
 PRAGMA temp_store=FILE;
 PRAGMA temp.cache_size=-2048;
 CREATE TEMP TABLE IF NOT EXISTS pending_files(
 batch TEXT NOT NULL, title TEXT NOT NULL, library TEXT NOT NULL, path TEXT NOT NULL
 );
 CREATE TABLE IF NOT EXISTS snapshots(
 source TEXT PRIMARY KEY, binding TEXT NOT NULL, updated INTEGER NOT NULL,
 etag TEXT NOT NULL, syncing INTEGER NOT NULL, skipped INTEGER NOT NULL,
 abnormal INTEGER NOT NULL, episode_error TEXT NOT NULL, episode_count INTEGER NOT NULL
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS stream_indexes(
 source TEXT PRIMARY KEY REFERENCES snapshots(source) ON DELETE CASCADE,
 body BLOB NOT NULL
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS library_parts(
 source TEXT NOT NULL REFERENCES snapshots(source) ON DELETE CASCADE,
 library TEXT NOT NULL,title TEXT NOT NULL,body BLOB NOT NULL,
 PRIMARY KEY(source,library,title)
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS local_receipts(
 source TEXT NOT NULL REFERENCES snapshots(source) ON DELETE CASCADE,
 library TEXT NOT NULL, item TEXT NOT NULL, series TEXT NOT NULL,
 title TEXT NOT NULL, episode INTEGER NOT NULL,
 PRIMARY KEY(library,item)
 ) WITHOUT ROWID;
 CREATE INDEX IF NOT EXISTS receipts_by_title ON local_receipts(title,episode);
 CREATE INDEX IF NOT EXISTS receipts_by_series ON local_receipts(library,series);
 CREATE TABLE IF NOT EXISTS local_items(
 source TEXT PRIMARY KEY REFERENCES snapshots(source) ON DELETE CASCADE,
 ids TEXT NOT NULL
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS local_files(
 source TEXT PRIMARY KEY REFERENCES snapshots(source) ON DELETE CASCADE,
 files TEXT NOT NULL
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS local_file_paths(
 source TEXT NOT NULL REFERENCES snapshots(source) ON DELETE CASCADE,
 title TEXT NOT NULL, library TEXT NOT NULL, path TEXT NOT NULL,
 PRIMARY KEY(source,title,library,path)
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS poster_sources(
 source TEXT PRIMARY KEY REFERENCES snapshots(source) ON DELETE CASCADE
 ) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS titles(
 source TEXT NOT NULL REFERENCES snapshots(source) ON DELETE CASCADE,
 kind TEXT NOT NULL CHECK(kind IN ('movie','tv')), tmdb INTEGER NOT NULL CHECK(tmdb>0),
 name TEXT NOT NULL, year INTEGER NOT NULL, offered INTEGER NOT NULL, quality TEXT NOT NULL,
 paths TEXT NOT NULL, PRIMARY KEY(source,kind,tmdb)
 ) WITHOUT ROWID;
 CREATE INDEX IF NOT EXISTS titles_by_tmdb ON titles(kind,tmdb,source);
 CREATE TABLE IF NOT EXISTS episodes(
 source TEXT NOT NULL REFERENCES snapshots(source) ON DELETE CASCADE,
 tmdb INTEGER NOT NULL, season INTEGER NOT NULL CHECK(season>0), episode INTEGER NOT NULL CHECK(episode BETWEEN 1 AND 999),
 PRIMARY KEY(source,tmdb,season,episode)
 ) WITHOUT ROWID;
`

func (n *node) binding(src string) string {
	if src == localSource {
		if !n.cfg.catalogReady() {
			return ""
		}
		p := n.cfg.prefs
		return fingerprint([]any{"host", p.ServerID, p.LibraryIDs, p.IndexEpisodes, p.Videos()})
	}
	p := n.cfg.Peers[src]
	if p == nil || p.URL == "" {
		return ""
	}
	return fingerprint([]any{policyID(src, p), n.cfg.prefs.Videos()})
}
func (n *node) openCatalog() error {
	filename := filepath.Join(n.cfg.dataDir, n.cfg.Name+".catalog.db")
	if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	f.Close()
	db, err := sql.Open("sqlite", filename)
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	n.catalog.db = db
	if _, err = db.Exec(schema); err != nil {
		return err
	}
	rows, err := db.Query("SELECT source,binding FROM snapshots ORDER BY source")
	if err != nil {
		return err
	}
	known := map[string]string{}
	for rows.Next() {
		var s, k string
		if err = rows.Scan(&s, &k); err != nil {
			rows.Close()
			return err
		}
		known[s] = k
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	if binding := known[localSource]; binding != "" && binding == n.binding(localSource) {
		if err := n.catalog.migrateFiles(); err != nil {
			return err
		}
	}
	n.matches = map[string]pairResult{}
	n.arrivals = map[string][]int{}
	for src, k := range known {
		if k == "" || k != n.binding(src) {
			if err = n.catalog.drop(src); err != nil {
				return err
			}
			continue
		}
		l, err := n.catalog.read(src)
		if err != nil {
			return err
		}
		if src == localSource {
			l.versionCatalog()
			n.own = l
			if err := n.finishInterruptedPass(); err != nil {
				return err
			}
		} else {
			n.peers[src] = l
		}
	}
	if len(n.own.Titles) > 0 {
		if err = readReceipts(db, n.arrivals, ""); err != nil {
			return err
		}
		for name := range n.peers {
			match, e := sqlCompare(db, name)
			if e != nil {
				return e
			}
			n.matches[name] = match
		}
	}
	return nil
}
func (c catalogStore) drop(src string) error {
	if c.db == nil {
		return nil
	}
	_, err := c.db.Exec("DELETE FROM snapshots WHERE source=?", src)
	return err
}
func (c catalogStore) read(src string) (Library, error) {
	l := Library{Titles: Book{}, Offers: map[string]bool{}, Quality: map[string]string{}, paths: map[string][]string{}, Episodes: map[string][]int{}}
	var updated int64
	if err := c.db.QueryRow("SELECT updated,etag,syncing,skipped,abnormal,episode_error,EXISTS(SELECT 1 FROM poster_sources p WHERE p.source=snapshots.source) FROM snapshots WHERE source=?", src).Scan(&updated, &l.etag, &l.Updating, &l.skipped, &l.abnormal, &l.episodeError, &l.Posters); err != nil {
		return l, err
	}
	l.Updated = time.Unix(0, updated)
	if err := l.loadStreams(c, src); err != nil && err != sql.ErrNoRows {
		return l, err
	}
	if src == localSource {
		parts, err := c.loadParts()
		if err != nil {
			return l, err
		}
		l.parts = parts
		if parts != nil {
			l.partVersion = fingerprint(parts)
		}
		l.fileDirs = map[string][]mediaDir{}
		files, err := c.db.Query("SELECT title,library,path FROM local_file_paths WHERE source=?", src)
		if err != nil {
			return l, err
		}
		for files.Next() {
			var id, library, file string
			if err = files.Scan(&id, &library, &file); err != nil {
				files.Close()
				return l, err
			}
			l.rememberDir(id, library, file)
		}
		files.Close()
		if err = files.Err(); err != nil {
			return l, err
		}
		var ids string
		err = c.db.QueryRow("SELECT ids FROM local_items WHERE source=?", src).Scan(&ids)
		switch err {
		case sql.ErrNoRows: // Snapshots from the previous version have no item IDs.
		case nil:
			if json.Unmarshal([]byte(ids), &l.itemIDs) != nil {
				return l, invalid
			}
		default:
			return l, err
		}
	}
	rows, err := c.db.Query("SELECT kind||'/'||tmdb,name,year,offered,quality,paths FROM titles WHERE source=?", src)
	if err != nil {
		return l, err
	}
	defer rows.Close()
	for rows.Next() {
		var t Title
		var offer bool
		var q, p string
		if err = rows.Scan(&t.ID, &t.Name, &t.Year, &offer, &q, &p); err != nil {
			return l, err
		}
		l.Titles[t.ID] = t
		if offer {
			l.Offers[t.ID] = true
		}
		if q != "" {
			l.Quality[t.ID] = q
		}
		if src == localSource && p != "" {
			var dirs []string
			if json.Unmarshal([]byte(p), &dirs) != nil {
				return l, invalid
			}
			l.paths[t.ID] = dirs
		}
	}
	if err = rows.Err(); err != nil {
		return l, err
	}
	rows.Close()
	eps, err := c.db.Query("SELECT tmdb,season*1000+episode FROM episodes WHERE source=? ORDER BY tmdb,season,episode", src)
	if err != nil {
		return l, err
	}
	defer eps.Close()
	var id string
	var last int64
	for eps.Next() {
		var ref int64
		var ep int
		if err = eps.Scan(&ref, &ep); err != nil {
			return l, err
		}
		if ref != last {
			id = "tv/" + strconv.FormatInt(ref, 10)
			last = ref
		}
		l.Episodes[id] = append(l.Episodes[id], ep)
	}
	return l, eps.Err()
}

// Write one complete source in a transaction. Local STRM paths never enter
// the peer catalog. Binding prevents restoration after a credential change.
func writeSource(tx *sql.Tx, src, binding string, l Library) error {
	if binding == "" || len(l.Titles) == 0 && !l.STRM || l.Updated.IsZero() {
		return invalid
	}
	if _, err := tx.Exec("DELETE FROM snapshots WHERE source=?", src); err != nil {
		return err
	}
	count := 0
	for id, v := range l.Episodes {
		if !strings.HasPrefix(id, "tv/") || l.Titles[id].ID != id || !validEpisodes(v) {
			return invalid
		}
		count += len(v)
	}
	if _, err := tx.Exec("INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?,?)", src, binding, l.Updated.UnixNano(), l.etag, l.Updating, l.skipped, l.abnormal, l.episodeError, count); err != nil {
		return err
	}
	if l.STRM || l.streams != nil {
		raw, err := json.Marshal(l.streams)
		if err != nil {
			return err
		}
		if _, err = tx.Exec("INSERT INTO stream_indexes VALUES(?,?)", src, raw); err != nil {
			return err
		}
	}
	if src == localSource {
		if err := l.parts.save(tx); err != nil {
			return err
		}
	}
	if src == localSource && len(l.itemIDs) > 0 {
		ids, err := json.Marshal(l.itemIDs)
		if err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO local_items(source,ids) VALUES(?,?)", src, string(ids)); err != nil {
			return err
		}
	}
	if src == localSource && l.fileBatch != "" {
		_, err := tx.Exec(`INSERT OR IGNORE INTO local_file_paths
			SELECT ?,title,library,path FROM pending_files WHERE batch=? AND (?=0 OR title LIKE 'movie/%')`,
			src, l.fileBatch, l.moviesOnly)
		if err != nil {
			return err
		}
	}
	if src != localSource && l.Posters {
		if _, err := tx.Exec("INSERT INTO poster_sources(source) VALUES (?)", src); err != nil {
			return err
		}
	}
	items, err := tx.Prepare("INSERT INTO titles VALUES(?,?,?,?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer items.Close()
	eps, err := tx.Prepare("INSERT INTO episodes SELECT ?,?,CAST(value/1000 AS INTEGER),value%1000 FROM json_each(?)")
	if err != nil {
		return err
	}
	defer eps.Close()
	for id, t := range l.Titles {
		if !validID.MatchString(id) || t.ID != id {
			return invalid
		}
		kind, num, _ := strings.Cut(id, "/")
		dirs := ""
		if src == localSource && len(l.paths[id]) > 0 {
			raw, _ := json.Marshal(l.paths[id])
			dirs = string(raw)
		}
		if _, err = items.Exec(src, kind, num, t.Name, t.Year, l.Offers[id], l.Quality[id], dirs); err != nil {
			return err
		}
		if v := l.Episodes[id]; len(v) > 0 {
			raw, _ := json.Marshal(v)
			if _, err = eps.Exec(src, num, string(raw)); err != nil {
				return err
			}
		}
	}
	return nil
}

type catalogQuery interface {
	Query(string, ...any) (*sql.Rows, error)
	QueryRow(string, ...any) *sql.Row
}

// Compare only materialized rows. A nil value means a whole title is missing.
// Episode differences require observed numbers on both sides.
func sqlCompare(q catalogQuery, peer string) (pairResult, error) {
	m := pairResult{Comparison: Comparison{Name: peer}, Need: map[string][]int{}, Give: map[string][]int{}}
	var localE, remoteE int
	totals := func(src string, c *Counts, n *int) error {
		return q.QueryRow(`SELECT (SELECT count(*) FROM titles WHERE source=s.source AND kind='movie'),
   (SELECT count(*) FROM titles WHERE source=s.source AND kind='tv'), episode_count FROM snapshots s WHERE source=?`, src).Scan(&c.Movies, &c.TV, n)
	}
	if err := totals(localSource, &m.Local, &localE); err != nil {
		return m, err
	}
	if err := totals(peer, &m.Other, &remoteE); err != nil {
		return m, err
	}
	m.Episodes = localE > 0 && remoteE > 0
	if m.Episodes {
		if err := q.QueryRow(`SELECT count(*) FROM (SELECT tmdb FROM episodes WHERE source=? INTERSECT SELECT tmdb FROM episodes WHERE source=?)`, localSource, peer).Scan(&m.Comparable); err != nil {
			return m, err
		}
	}
	side := func(src, dest string, gaps map[string][]int, whole *Counts, shows, files *int) error {
		r, err := q.Query(`SELECT a.kind||'/'||a.tmdb FROM titles a LEFT JOIN titles b ON b.source=? AND a.kind=b.kind AND a.tmdb=b.tmdb
   WHERE a.source=? AND b.tmdb IS NULL`, dest, src)
		if err != nil {
			return err
		}
		defer r.Close()
		for r.Next() {
			var id string
			if err = r.Scan(&id); err != nil {
				return err
			}
			gaps[id] = nil
			whole.add(id)
		}
		if err = r.Err(); err != nil {
			return err
		}
		r.Close()
		if !m.Episodes {
			return nil
		}
		e, err := q.Query(`SELECT 'tv/'||a.tmdb,a.season*1000+a.episode FROM episodes a
   WHERE a.source=? AND EXISTS (SELECT 1 FROM episodes b WHERE b.source=? AND b.tmdb=a.tmdb)
   AND NOT EXISTS (SELECT 1 FROM episodes b WHERE b.source=? AND b.tmdb=a.tmdb AND b.season=a.season AND b.episode=a.episode)
   ORDER BY a.tmdb,a.season,a.episode`, src, dest, dest)
		if err != nil {
			return err
		}
		defer e.Close()
		for e.Next() {
			var id string
			var code int
			if err = e.Scan(&id, &code); err != nil {
				return err
			}
			if len(gaps[id]) == 0 {
				(*shows)++
			}
			gaps[id] = append(gaps[id], code)
			(*files)++
		}
		return e.Err()
	}
	if e := side(peer, localSource, m.Need, &m.Mine, &m.GapShows, &m.GapEpisodes); e != nil {
		return m, e
	}
	if e := side(localSource, peer, m.Give, &m.Theirs, &m.TheirShows, &m.TheirEpisodes); e != nil {
		return m, e
	}
	m.Common = Counts{m.Local.Movies - m.Theirs.Movies, m.Local.TV - m.Theirs.TV}
	return m, nil
}

// On the first scan, titles are already complete before the optional
// episode pass starts. A cancellation or restart must not leave peers
// polling a snapshot that will never finish.
func (n *node) finishInterruptedPass() error {
	if !n.own.Updating {
		return nil
	}
	const message = "上次单集同步中断，已保留整部片单。请刷新清单后再比对缺集。"
	if n.catalog.db != nil {
		if _, err := n.catalog.db.Exec("UPDATE snapshots SET syncing=0,episode_error=? WHERE source=?", message, localSource); err != nil {
			return err
		}
	}
	n.own.Updating = false
	n.own.episodeError = message
	return nil
}

// A repeat scan often changes only the timestamp. Keep the rows, paths and
// already computed differences if every indexed value is unchanged.
func (n *node) persistOwn(next Library) error {
	old := n.own
	if n.catalog.db != nil && old.titleVersion != "" && old.titleVersion == next.titleVersion &&
		old.streamVersion == next.streamVersion && old.partVersion == next.partVersion && old.episodeVersion == next.episodeVersion && !old.Updating && maps.Equal(old.itemIDs, next.itemIDs) &&
		maps.EqualFunc(old.paths, next.paths, slices.Equal[[]string]) &&
		old.episodeError != legacyIndexTooLarge && old.fileHash == next.fileHash && maps.EqualFunc(old.fileDirs, next.fileDirs, slices.Equal[[]mediaDir]) {
		res, err := n.catalog.db.Exec("UPDATE snapshots SET updated=?, skipped=?, abnormal=?, episode_error=? WHERE source=? AND binding=?", next.Updated.UnixNano(), next.skipped, next.abnormal, next.episodeError, localSource, n.binding(localSource))
		if err != nil {
			return err
		}
		if count, err := res.RowsAffected(); err == nil && count == 1 {
			if len(n.arrivals) > 0 {
				if _, err = n.catalog.db.Exec("DELETE FROM local_receipts"); err != nil {
					return err
				}
				clear(n.arrivals)
			}
			return nil
		}
	}
	return n.indexSnapshot(localSource, next)
}

// The writer lock is held by the caller. Publish the pair cache only once the
// transaction (including all index lookups) has succeeded.
func (n *node) indexSnapshot(src string, l Library) error {
	if n.catalog.db == nil {
		return nil
	}
	tx, err := n.catalog.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = writeSource(tx, src, n.binding(src), l); err != nil {
		return err
	}
	next := map[string]pairResult{}
	if src == localSource {
		for name := range n.peers {
			if next[name], err = sqlCompare(tx, name); err != nil {
				return err
			}
		}
	} else if len(n.own.Titles) > 0 {
		if next[src], err = sqlCompare(tx, src); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if src == localSource {
		clear(n.arrivals)
	}
	for k, v := range next {
		n.matches[k] = v
	}
	return nil
}

// Only isolated test fixtures have no database.
func (n *node) comparison(name string) pairResult {
	if n.catalog.db != nil {
		return n.applyArrivals(n.matches[name], n.peers[name])
	}
	b := n.peers[name]
	m := pairResult{Comparison: compareLibraries(name, n.own, b), Need: map[string][]int{}, Give: map[string][]int{}}
	collect := func(a, b Library, dst map[string][]int) {
		for id := range b.Titles {
			if _, ok := a.Titles[id]; !ok {
				dst[id] = nil
			} else if v := diffEpisodes(a.Episodes[id], b.Episodes[id]); len(v) > 0 {
				dst[id] = v
			}
		}
	}
	collect(n.own, b, m.Need)
	collect(b, n.own, m.Give)
	return n.applyArrivals(m, b)
}
