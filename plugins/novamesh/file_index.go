package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"path"
	"slices"
	"strings"
	"time"
)

// Only a directory and library membership are needed to advertise an offer.
// Keep individual episode paths on disk, including for shows with no episode
// numbers. Nothing from this index is serialized into a peer catalog.
type mediaDir struct {
	library, dir string
	strm         bool
}

func (l *Library) rememberDir(id, library, file string) {
	dir := path.Dir(file)
	d := mediaDir{library, dir, strings.EqualFold(path.Ext(file), ".strm")}
	if !slices.Contains(l.fileDirs[id], d) {
		d.dir = strings.Clone(dir)
		l.fileDirs[id] = append(l.fileDirs[id], d)
	}
}

// SQLite has one connection. Do not keep a transaction open across host RPCs.
// A cancelled scan and its replacement can briefly overlap, so each has its
// own staging ID. Only writeSource promotes staged rows into a snapshot.
type fileStage struct {
	profile *Profile
	scoped  bool
	db      *sql.DB
	id      string
	args    []any
	sum     hash.Hash
	err     error
}

func (s *fileStage) add(l *Library, id string, item catalogItem) {
	s.indexStream(l, id, item)
	if !item.IndexFiles || item.LibraryID == "" || s.err != nil {
		return
	}
	add := func(name string) {
		name = strings.ReplaceAll(name, "\\", "/")
		if !browseDir(name) || (!videoExt.MatchString(name) && !strings.EqualFold(path.Ext(name), ".strm")) {
			return
		}
		if s.sum == nil {
			s.id, s.sum = key(), sha256.New()
		}
		l.rememberDir(id, item.LibraryID, name)
		// None of these fields admits NUL. Include the full path in the
		// comparison, even when a rename left its parent directory unchanged.
		for _, part := range []string{id, item.LibraryID, name} {
			io.WriteString(s.sum, part)
			s.sum.Write([]byte{0})
		}
		s.args = append(s.args, s.id, id, item.LibraryID, name)
		if len(s.args) >= 4*200 {
			s.flush()
		}
	}
	add(item.Path)
	for _, v := range item.Versions {
		if v != item.Path && s.err == nil {
			add(v)
		}
	}
}

func (s *fileStage) flush() {
	if s.err != nil || len(s.args) == 0 {
		return
	}
	values := strings.Repeat("(?,?,?,?),", len(s.args)/4)
	_, s.err = s.db.Exec("INSERT INTO pending_files VALUES "+strings.TrimSuffix(values, ","), s.args...)
	clear(s.args)
	s.args = s.args[:0]
}

func (s *fileStage) finish(l *Library) error {
	s.flush()
	if s.err != nil {
		return errors.New("无法写入文件索引，请检查插件数据目录的剩余空间")
	}
	if s.sum != nil {
		l.fileBatch = s.id
		l.fileHash = string(s.sum.Sum(nil))
	}
	return nil
}

func (s *fileStage) close() {
	if s.id != "" {
		_, _ = s.db.Exec("DELETE FROM pending_files WHERE batch=?", s.id)
	}
}

// Validate the snapshot as part of the lookup. A concurrent rescan or scope
// reset must not mix the old authorization decision with new paths.
func (c catalogStore) titleFiles(ctx context.Context, updated time.Time, id string, access fileAccess) ([]mediaFile, error) {
	return c.readTitleFiles(ctx, updated, id, access, false)
}
func (c catalogStore) readTitleFiles(ctx context.Context, updated time.Time, id string, access fileAccess, strmOnly bool) ([]mediaFile, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT f.library,f.path FROM local_file_paths f
		JOIN snapshots s ON s.source=f.source WHERE f.source=? AND f.title=? AND s.updated=?`, localSource, id, updated.UnixNano())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []mediaFile
	for rows.Next() {
		var f mediaFile
		if err = rows.Scan(&f.LibraryID, &f.Path); err != nil {
			return nil, err
		}
		if strmOnly && !f.location().strm || !access.candidate(f.location()) {
			continue
		}
		if len(files) >= 500 {
			return nil, invalid
		}
		files = append(files, f)
	}
	return files, rows.Err()
}

const legacyIndexTooLarge = "旧版文件索引过大，请刷新清单重建文件分享索引。"

// Version 0.3.0 used one JSON value for every local path. Read this value
// only once, before restoring the rest of the catalogs. Decode one file at a
// time. Never materialize oversized legacy values in the SQLite driver.
func (c catalogStore) migrateFiles() error {
	var size int64
	err := c.db.QueryRow("SELECT octet_length(files) FROM local_files WHERE source=?", localSource).Scan(&size)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if size > 64<<20 {
		_, err = c.db.Exec("UPDATE snapshots SET episode_error=? WHERE source=?", legacyIndexTooLarge, localSource)
		return err
	}
	tx, err := c.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var raw string
	if err = tx.QueryRow("SELECT files FROM local_files WHERE source=?", localSource).Scan(&raw); err != nil {
		return err
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	token := func(want json.Delim) bool { v, e := dec.Token(); return e == nil && v == want }
	if !token('{') {
		return invalid
	}
	stmt, err := tx.Prepare("INSERT OR IGNORE INTO local_file_paths VALUES (?,?,?,?)")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for dec.More() {
		k, e := dec.Token()
		id, ok := k.(string)
		if e != nil || !ok || !validID.MatchString(id) || !token('[') {
			return invalid
		}
		for dec.More() {
			var f mediaFile
			if dec.Decode(&f) != nil || !browseDir(f.Path) || f.LibraryID == "" {
				return invalid
			}
			if _, err = stmt.Exec(localSource, id, f.LibraryID, f.Path); err != nil {
				return err
			}
		}
		if !token(']') {
			return invalid
		}
	}
	if !token('}') {
		return invalid
	}
	if _, err = dec.Token(); err != io.EOF {
		return invalid
	}
	if _, err = tx.Exec("DELETE FROM local_files WHERE source=?", localSource); err != nil {
		return err
	}
	return tx.Commit()
}
