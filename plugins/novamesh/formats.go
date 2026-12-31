package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

const defaultVideoFormats = "mkv mp4 ts m2ts m4v avi mov tp webm"
const defaultSubtitleFormats = "srt ass ssa sub idx sup"

func (p Profile) Videos() string    { return cmp.Or(p.VideoFormats, defaultVideoFormats) }
func (p Profile) Subtitles() string { return cmp.Or(p.SubtitleFormats, defaultSubtitleFormats) }

type videoFormatsKey struct{}

func formatsFrom(ctx context.Context) string {
	f, _ := ctx.Value(videoFormatsKey{}).(string)
	return cmp.Or(f, defaultVideoFormats)
}

var formatRE = regexp.MustCompile("^[a-z0-9]{1,16}$")

func normalizeFormats(raw string) (string, error) {
	var list []string
	for _, x := range splitWords(strings.ToLower(raw)) {
		ext := strings.TrimPrefix(x, ".")
		if !formatRE.MatchString(ext) || strings.Contains(" strm exe cmd bat ps1 com sh js html htm dll msi scr lnk url desktop app php py jar vbs ", " "+ext+" ") {
			return "", errors.New("不支持该扩展名，请填 1 至 16 个英文字母或数字，不能包含路径、脚本或 STRM")
		}
		if !slices.Contains(list, ext) {
			list = append(list, ext)
		}
	}
	if len(list) == 0 || len(list) > 64 {
		return "", errors.New("每类请指定 1 至 64 个扩展名")
	}
	return strings.Join(list, " "), nil
}
func allows(formats, name string) bool {
	ext := strings.ToLower(strings.TrimPrefix(path.Ext(name), "."))
	return formatRE.MatchString(ext) && strings.Contains(" "+formats+" ", " "+ext+" ")
}
func validMediaName(name string) bool {
	return name != "" && len(name) <= 255 && !strings.HasPrefix(name, ".") && strings.TrimSpace(name) == name && !strings.ContainsAny(name, "/\\") && strings.IndexFunc(name, unicode.IsControl) < 0
}

// The index contains no source URLs, credentials or video paths. An exact
// STRM is re-opened before serving each authorized manifest.
type streamIndex map[string]map[string][]streamMark
type streamMark struct {
	NameKey string
	Ext     string
	Episode int
	Mapped  bool
}

func (s *fileStage) indexStream(l *Library, id string, x catalogItem) {
	if s == nil || s.profile == nil {
		return
	}
	p := s.profile
	episode := 0
	if x.SeriesID != "" {
		if ambiguousEpisode(path.Base(strings.ReplaceAll(x.Path, "\\", "/"))) || x.Season < 1 || x.Season > 9999 || x.Episode < 1 || x.Episode > 999 || x.EpisodeEnd != 0 && x.EpisodeEnd != x.Episode {
			return
		}
		episode = x.Season*1000 + x.Episode
	}
	for i, local := range append([]string{x.Path}, x.Versions...) {
		if i > 0 && local == x.Path {
			continue
		}
		local = strings.ReplaceAll(local, "\\", "/")
		if !browseDir(local) || !strings.EqualFold(path.Ext(local), ".strm") {
			continue
		}
		dir := path.Dir(local)
		root, err := os.OpenRoot(dir)
		if err != nil {
			continue
		}
		target := readStreamPath(root, path.Base(local), p.Videos())
		root.Close()
		if target == "" {
			continue
		}
		if episode != 0 && (ambiguousEpisode(path.Base(target)) || episodeOf(path.Base(target)) != episode) {
			continue
		}
		remote := mapDir(*p, dir)
		a := fileAccess{profile: *p}
		mapped := remote != "" && targetMatches(*p, dir, target, remote) || a.implicitSTRM(mediaDir{dir: dir, strm: true}) && under(p.Roots, path.Dir(target))
		if l.streams[x.LibraryID] == nil {
			l.streams[x.LibraryID] = map[string][]streamMark{}
		}
		rows := l.streams[x.LibraryID]
		rows[id] = append(rows[id], streamMark{NameKey: fingerprint(path.Base(target)), Ext: strings.ToLower(path.Ext(target)), Episode: episode, Mapped: mapped})
	}
}
func (l Library) streamView(formats string, pol Policy, access fileAccess) Library {
	result := Library{Updated: l.Updated, Updating: l.Updating, Titles: Book{}, Offers: map[string]bool{}, Episodes: map[string][]int{}, STRM: true}
	for lib, items := range l.streams {
		if !pol.Visible(lib) {
			continue
		}
		granted := slices.Contains(access.libraries, lib)
		for id, marks := range items {
			if l.Titles[id].ID != id {
				continue
			}
			offered := access.offers(l.fileDirs[id])
			for _, m := range marks {
				if !allows(formats, "x"+m.Ext) || !allows(access.profile.Videos(), "x"+m.Ext) {
					continue
				}
				// A grant for one library must not advertise another library's episodes.
				if offered && (!granted || !m.Mapped) {
					continue
				}
				if m.Episode > 0 && len(l.Episodes[id]) > 0 {
					if _, found := slices.BinarySearch(l.Episodes[id], m.Episode); !found {
						continue
					}
				}
				result.Titles[id] = l.Titles[id]
				if offered && granted && m.Mapped {
					result.Offers[id] = true
				}
				if pol.Episodes && m.Episode > 0 && len(l.Episodes[id]) > 0 {
					result.Episodes[id] = append(result.Episodes[id], m.Episode)
				}
			}
		}
	}
	for id, list := range result.Episodes {
		slices.Sort(list)
		result.Episodes[id] = slices.Compact(list)
	}
	return result
}

// A manual grant may cover a whole directory. For a STRM-only request,
// exclude unrelated videos in that directory, even if their extension matches.
func (l Library) streamNames(id string, pol Policy, access fileAccess, manual bool) map[string]bool {
	names := map[string]bool{}
	for lib, items := range l.streams {
		if !pol.Visible(lib) || !manual && !slices.Contains(access.libraries, lib) {
			continue
		}
		for _, m := range items[id] {
			if !manual && !m.Mapped {
				continue
			}
			if m.Episode > 0 && len(l.Episodes[id]) > 0 {
				if _, ok := slices.BinarySearch(l.Episodes[id], m.Episode); !ok {
					continue
				}
			}
			names[m.NameKey] = true
		}
	}
	return names
}
func (l *Library) loadStreams(c catalogStore, src string) error {
	var raw []byte
	if err := c.db.QueryRow("SELECT body FROM stream_indexes WHERE source=?", src).Scan(&raw); err != nil {
		return err
	}
	if src == localSource {
		if json.Unmarshal(raw, &l.streams) != nil {
			return invalid
		}
		l.streamVersion = fingerprint(l.streams)
	} else {
		l.STRM = true
	}
	return nil
}
