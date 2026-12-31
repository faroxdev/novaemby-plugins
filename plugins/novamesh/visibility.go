package main

import (
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
)

// A shared TMDB ID is not sufficient to reconstruct a library boundary.
// Keep per-library title metadata, paths and episode numbers locally only.
type catalogPart struct {
	Title    Title
	Item     string
	Paths    []string
	Episodes []int
}
type catalogParts map[string]map[string]*catalogPart

func (p catalogParts) add(x catalogItem, t Title, dir string, episode int) {
	if p == nil || x.LibraryID == "" {
		return
	}
	if p[x.LibraryID] == nil {
		p[x.LibraryID] = map[string]*catalogPart{}
	}
	row := p[x.LibraryID][t.ID]
	if row == nil {
		if episode != 0 {
			return
		}
		row = &catalogPart{Title: t, Item: x.ID}
		p[x.LibraryID][t.ID] = row
	}
	if episode != 0 {
		row.Episodes = append(row.Episodes, episode)
	}
	dir = strings.ReplaceAll(dir, "\\", "/")
	if len(row.Paths) < 100 && browseDir(dir) && dir != "/" && !slices.Contains(row.Paths, dir) {
		row.Paths = append(row.Paths, dir)
	}
}
func (p catalogParts) save(tx *sql.Tx) error {
	if len(p) == 0 {
		return nil
	}
	st, err := tx.Prepare("INSERT INTO library_parts VALUES(?,?,?,?)")
	if err != nil {
		return err
	}
	defer st.Close()
	for lib, items := range p {
		for id, item := range items {
			raw, err := json.Marshal(item)
			if err != nil {
				return err
			}
			if _, err = st.Exec(localSource, lib, id, raw); err != nil {
				return err
			}
		}
	}
	return nil
}
func (c catalogStore) loadParts() (catalogParts, error) {
	rows, err := c.db.Query("SELECT library,title,body FROM library_parts WHERE source=?", localSource)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var parts catalogParts
	for rows.Next() {
		var lib, id string
		var raw []byte
		var item catalogPart
		if rows.Scan(&lib, &id, &raw) != nil || json.Unmarshal(raw, &item) != nil || item.Title.ID != id {
			return nil, invalid
		}
		if parts == nil {
			parts = catalogParts{}
		}
		if parts[lib] == nil {
			parts[lib] = map[string]*catalogPart{}
		}
		parts[lib][id] = &item
	}
	return parts, rows.Err()
}
func (p Policy) Visible(id string) bool {
	return !p.Restricted || slices.Contains(p.CatalogLibraries, id)
}
func (p Policy) visibleTitle(l Library, id string, selected []string) bool {
	if !p.Restricted {
		return l.Titles[id].ID == id
	}
	for _, lib := range selected {
		if p.Visible(lib) && (len(selected) == 1 && l.Titles[id].ID == id || l.parts[lib][id] != nil) {
			return true
		}
	}
	return false
}
func (p Policy) project(l Library, selected []string, only string) Library {
	if !p.Restricted || len(selected) == 1 && p.Visible(selected[0]) {
		return l
	}
	out := Library{streams: l.streams, Titles: Book{}, Updated: l.Updated, Updating: l.Updating, fileDirs: l.fileDirs, Episodes: map[string][]int{}, paths: map[string][]string{}, itemIDs: map[string]string{}}
	merge := func(id string, part *catalogPart) {
		if part == nil {
			return
		}
		out.Titles[id] = part.Title
		if p.Episodes && len(part.Episodes) > 0 {
			out.Episodes[id] = append(out.Episodes[id], part.Episodes...)
		}
		if only != "" {
			out.paths[id] = append(out.paths[id], part.Paths...)
			out.itemIDs[id] = part.Item
		}
	}
	for _, lib := range selected {
		if !p.Visible(lib) {
			continue
		}
		if only != "" {
			merge(only, l.parts[lib][only])
			continue
		}
		for id, part := range l.parts[lib] {
			merge(id, part)
		}
	}
	for id, eps := range out.Episodes {
		slices.Sort(eps)
		out.Episodes[id] = slices.Compact(eps)
	}
	return out
}
