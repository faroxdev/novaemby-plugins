package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"
)

type Title struct {
	ID, Name string
	Year     int
}
type Book map[string]Title
type Library struct {
	STRM                         bool `json:",omitempty"`
	streams                      streamIndex
	streamVersion                string
	parts                        catalogParts
	partVersion                  string
	Posters                      bool `json:",omitempty"`
	Updating                     bool `json:",omitempty"`
	etag                         string
	titleVersion, episodeVersion string
	Updated                      time.Time
	Titles                       Book
	Offers                       map[string]bool
	Episodes                     map[string][]int  `json:",omitempty"`
	Quality                      map[string]string `json:",omitempty"`
	// The server's local filesystem layout never belongs to the peer protocol.
	paths               map[string][]string
	itemIDs             map[string]string
	fileDirs            map[string][]mediaDir
	fileBatch, fileHash string
	moviesOnly          bool
	skipped, abnormal   int
	episodeError        string
}

// Keep peer-visible content versions independent of scan times, paths and
// local diagnostics. Compute once per scan, never on each polling request.
func (l *Library) versionCatalog() {
	if l.titleVersion == "" {
		l.titleVersion = fingerprint(l.Titles)
	}
	if len(l.Episodes) > 0 {
		l.episodeVersion = fingerprint(l.Episodes)
	}
}

var client = &http.Client{Timeout: 35 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
var invalid = errors.New("目录响应无效")

func strict(r io.Reader, v any) error {
	b, e := io.ReadAll(io.LimitReader(r, 32<<20+1))
	if e != nil || len(b) > 32<<20 || json.Unmarshal(b, v) != nil {
		return invalid
	}
	return nil
}

type catalogItem struct {
	ID, Name, Path, TMDB, SeriesID, LibraryID string
	Versions                                  []string
	IndexFiles                                bool
	Year, Season, Episode, EpisodeEnd         int
}

type scanReport func(kind string, done, total int)
type catalogBrowse func(context.Context, string, scanReport, func(catalogItem)) error

func rawID(raw json.RawMessage) string { return strings.Trim(string(raw), `"`) }
func (l *Library) addDir(id, dir string) {
	dir = strings.ReplaceAll(dir, "\\", "/")
	if !strings.HasPrefix(dir, "/") || path.Clean(dir) != dir || dir == "/" || len(dir) > 2048 || strings.ContainsAny(dir, "\r\n\x00") || len(l.paths[id]) >= 100 || slices.Contains(l.paths[id], dir) {
		return
	}
	l.paths[id] = append(l.paths[id], dir)
}
func scanNova(ctx context.Context, stage *fileStage, browse, episodeBrowse catalogBrowse, includeEpisodes bool, report scanReport, publishTitles func(Library)) (Library, error) {
	l := Library{Titles: Book{}, paths: map[string][]string{}, itemIDs: map[string]string{}, fileDirs: map[string][]mediaDir{}}
	if stage != nil && stage.profile != nil {
		l.streams = streamIndex{}
	}
	if stage != nil && stage.scoped {
		l.parts = catalogParts{}
	}
	type seriesKey struct{ library, item string }
	series := map[seriesKey]string{}
	for _, kind := range []string{"Movie", "Series"} {
		err := browse(ctx, kind, report, func(x catalogItem) {
			id := "movie/" + x.TMDB
			if kind == "Series" {
				id = "tv/" + x.TMDB
			}
			if !validID.MatchString(id) || x.Name == "" || len(x.Name) > 1500 {
				l.skipped++
				return
			}
			l.Titles[id] = Title{id, x.Name, x.Year}
			// A local administrator can load native thumbnails using the host
			// session. Item IDs stay local, independent of the peer protocol.
			if hostObjectID.MatchString(x.ID) && x.ID != "0" {
				l.itemIDs[id] = x.ID
			}
			if kind == "Series" {
				if k := x.ID; k != "" && k != "null" {
					series[seriesKey{x.LibraryID, k}] = id
				}
				l.addDir(id, x.Path)
				l.parts.add(x, l.Titles[id], x.Path, 0)
			} else {
				stage.add(&l, id, x)
				dir := path.Dir(strings.ReplaceAll(x.Path, "\\", "/"))
				l.addDir(id, dir)
				l.parts.add(x, l.Titles[id], dir, 0)
			}
		})
		if err != nil {
			return Library{}, err
		}
	}
	if len(l.Titles) == 0 {
		return Library{}, errors.New("未读到有效电影或剧集，请检查媒体库范围和 TMDB 编号")
	}
	if len(l.Titles) > 200000 {
		return Library{}, errors.New("片单超过 20 万部，请缩小媒体库范围")
	}
	if err := stage.finish(&l); err != nil {
		return Library{}, err
	}
	l.versionCatalog()
	if episodeBrowse != nil && len(series) > 0 {
		// A complete title list is sufficient to compare whole movies and series.
		// Keep the per-episode path updates private until that scan also completes.
		if publishTitles != nil {
			early := l
			early.parts = nil
			early.streams = nil
			early.Updated = time.Now()
			early.Updating = true
			early.paths = maps.Clone(l.paths)
			early.fileDirs = maps.Clone(l.fileDirs)
			publishTitles(early)
		}
		episodes := map[string][]int{}
		e := episodeBrowse(ctx, "Episode", report, func(x catalogItem) {
			id := series[seriesKey{x.LibraryID, x.SeriesID}]
			if id == "" {
				return
			}
			stage.add(&l, id, x)
			if !includeEpisodes {
				return
			}
			s, a, z := x.Season, x.Episode, x.EpisodeEnd
			if z == 0 {
				z = a
			}
			if s == 0 || ambiguousEpisode(path.Base(strings.ReplaceAll(x.Path, "\\", "/"))) {
				return
			}
			if s < 1 || s > 9999 || a < 1 || z < a || z > 999 {
				l.abnormal++
				return
			}
			if z != a {
				return
			}
			episodes[id] = append(episodes[id], s*1000+a)
			dir := path.Dir(strings.ReplaceAll(x.Path, "\\", "/"))
			l.addDir(id, dir)
			l.parts.add(x, l.Titles[id], dir, s*1000+a)
		})
		if ctx.Err() != nil && publishTitles == nil {
			return Library{}, ctx.Err()
		}
		if e == nil {
			for k, v := range episodes {
				slices.Sort(v)
				episodes[k] = slices.Compact(v)
			}
			if err := stage.finish(&l); err != nil {
				return Library{}, err
			}
			l.Episodes = episodes
			l.versionCatalog()
		} else {
			// Never publish a partial inventory of a show's files.
			for _, items := range l.streams {
				for id := range items {
					if strings.HasPrefix(id, "tv/") {
						delete(items, id)
					}
				}
			}
			for id := range l.fileDirs {
				if strings.HasPrefix(id, "tv/") {
					delete(l.fileDirs, id)
				}
			}
			for _, items := range l.parts {
				for _, part := range items {
					part.Episodes = nil
				}
			}
			l.episodeError = e.Error()
			// Ignore even the episode batches already flushed to disk.
			l.moviesOnly = true
		}
	}
	if l.streams != nil {
		l.streamVersion = fingerprint(l.streams)
	}
	if l.parts != nil {
		l.partVersion = fingerprint(l.parts)
	}
	l.Updated = time.Now()
	return l, nil
}
