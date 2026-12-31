package main

import (
	"context"
	"errors"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

// Only an administrator starting an audit can extend the search to a
// receiver-side library. The sharing key's roots never authorize a write.
type subtitleSearch struct {
	Mapping
	receiver, catalog string
}
type subtitleLocation struct {
	dir, name string
	files     map[string]Video
}

func (m subtitleSearch) mapped(local string) string {
	if !browseDir(local) || !browseDir(m.To) {
		return ""
	}
	dest := ""
	switch {
	case m.From != "":
		if !under([]string{m.From}, local) {
			return ""
		}
		dest = path.Join(m.To, strings.TrimPrefix(local, m.From))
	case under([]string{m.To}, local):
		dest = local
	default:
		// A mount prefix may differ. Align only a unique whole directory
		// component of the administrator-selected root, never a partial name.
		parts := strings.Split(local, "/")
		key := path.Base(m.To)
		i := slices.Index(parts, key)
		if i < 0 || slices.Contains(parts[i+1:], key) {
			return ""
		}
		dest = path.Join(m.To, strings.Join(parts[i+1:], "/"))
	}
	if !under([]string{m.To}, dest) {
		return ""
	}
	return dest
}

// Query the host for the current item, including movies that arrived since
// the last NovaMesh sync. Never use a title string or a peer-supplied path.
func (n *node) organizedDir(ctx context.Context, search subtitleSearch, id string) (string, error) {
	n.mu.RLock()
	host, ok := n.hostCatalog.(sdkCatalog)
	ids := n.cfg.prefs.LibraryIDs
	ready := n.cfg.catalogReady() && n.binding(localSource) == search.catalog
	videos := n.cfg.prefs.Videos()
	n.mu.RUnlock()
	if !ok || !ready {
		return "", errors.New("请先选择整理后的 NovaEmby 媒体库")
	}
	r, err := host.matchTitle(ctx, ids, id)
	if err != nil {
		return "", errors.New("无法核对本机媒体库，请检查选库和宿主连接")
	}
	if r.Status == "unmatched" {
		return "", errors.New("原视频已移动，所选媒体库还未识别这部作品")
	}
	if r.Status != "matched" {
		return "", errors.New("本机匹配到多个版本或编号冲突，已跳过")
	}
	_, tmdb, _ := strings.Cut(id, "/")
	consistent := func(ids map[string]string) bool {
		for k, v := range ids {
			if strings.EqualFold(k, "tmdb") && v != tmdb {
				return false
			}
		}
		return true
	}
	var local string
	key := r.ItemID
	if x := r.Match; x != nil {
		if !consistent(x.ProviderIDs) || key != "" && x.ItemID != "" && x.ItemID != key {
			return "", errors.New("本机媒体编号冲突，已跳过")
		}
		if x.ItemID != "" {
			key = x.ItemID
		}
		local = x.Path
	}
	if local == "" && key != "" {
		item, err := host.host.Item(ctx, key)
		kind := "Movie"
		if strings.HasPrefix(id, "tv/") {
			kind = "Series"
		}
		if err != nil || item == nil || item.ID != key || item.Type != kind || !slices.Contains(ids, item.LibraryID) || !consistent(item.ProviderIDs) {
			return "", errors.New("无法确认整理后的媒体条目")
		}
		local = item.Path
	}
	local = strings.ReplaceAll(local, "\\", "/")
	if !browseDir(local) {
		return "", errors.New("宿主未提供可用的本机媒体路径")
	}
	if strings.HasPrefix(id, "movie/") {
		if !strings.EqualFold(path.Ext(local), ".strm") && !allows(videos, local) {
			return "", errors.New("当前媒体文件格式未开启")
		}
		if search.From == "" && search.To != "/" && strings.EqualFold(path.Ext(local), ".strm") {
			// A full STRM target under the selected CD2 root takes precedence
			// over a projected local folder. Never follow its URL.
			if root, e := os.OpenRoot(path.Dir(local)); e == nil {
				target := readStreamPath(root, path.Base(local), videos)
				root.Close()
				if target != "" && under([]string{search.To}, path.Dir(target)) {
					return path.Dir(target), nil
				}
			}
		}
		local = path.Dir(local)
	}
	if dir := search.mapped(local); dir != "" {
		return dir, nil
	}
	return "", errors.New("整理目录与媒体库路径不对应，请填写对应的 NovaEmby 根目录")
}

func subtitleFiles(dir string, entries []*pb.Entry) map[string]Video {
	files := make(map[string]Video, len(entries))
	for _, e := range entries {
		if e == nil {
			continue
		}
		k := foldedName(e.Name)
		if _, dup := files[k]; dup || !validMediaName(e.Name) || e.Forbidden || e.Directory || e.FileType != 1 || e.Full != "" && e.Full != path.Join(dir, e.Name) {
			files[k] = Video{}
			continue
		}
		files[k] = Video{e.Name, e.Size, strings.ToUpper(e.Hashes[2])}
	}
	return files
}

var seasonFolder = regexp.MustCompile(`(?i)^(?:season[ ._-]*|s|第)0*([1-9][0-9]{0,3})(?:季)?$`)
var ambiguousLocation = errors.New("有多份视频的大小和 SHA1 相同，请核对重复文件")

func (n *node) locateSubtitleVideo(ctx context.Context, d DirectoryReader, work Work, f TaskFile, target, videos string, original bool, search *subtitleSearch) (subtitleLocation, error) {
	var match subtitleLocation
	episode := 0
	if strings.HasPrefix(work.ID, "tv/") {
		episode = episodeOf(f.Name)
	}
	check := func(dir string, entries []*pb.Entry, first bool) error {
		files := subtitleFiles(dir, entries)
		if first {
			if v := files[foldedName(target)]; v.Name == target && v.Size == f.Size && v.SHA1 == f.SHA1 {
				match = subtitleLocation{dir, target, files}
				return nil
			}
		}
		if search == nil {
			return nil
		}
		for _, v := range files {
			if v.Size != f.Size || v.SHA1 != f.SHA1 || !allows(videos, v.Name) || strings.Contains(v.Name, ":") {
				continue
			}
			if strings.HasPrefix(work.ID, "tv/") && (episode == 0 || episodeOf(v.Name) != episode) {
				continue
			}
			if match.name != "" {
				return ambiguousLocation
			}
			match = subtitleLocation{dir, v.Name, files}
		}
		return nil
	}
	issue := errors.New("原视频已移动或大小、SHA1 不符，请选择整理后的 CD2 媒体库目录")
	if search == nil {
		issue = errors.New("原视频已移动或大小、SHA1 不符")
	}
	if original {
		entries, err := d.List(ctx, work.Dir)
		if err != nil {
			issue = errors.New("原接收目录不可用，请检查接收密钥")
		} else if err = check(work.Dir, entries, true); err != nil || match.name != "" {
			return match, err
		}
	}
	if search == nil || search.To == "" {
		return match, issue
	}
	dir, err := n.organizedDir(ctx, *search, work.ID)
	if err != nil {
		return match, err
	}
	entries, err := d.List(ctx, dir)
	if err != nil {
		return match, errors.New("无法读取整理后目录，请检查 CD2 接收密钥权限和路径对应关系")
	}
	if err = check(dir, entries, false); err != nil {
		return match, err
	}
	if episode > 0 {
		// Read only the corresponding season, never walk the entire library.
		var seasonDir string
		for _, e := range entries {
			if e == nil || e.Forbidden || (!e.Directory && e.FileType != 0) {
				continue
			}
			parts := seasonFolder.FindStringSubmatch(e.Name)
			if parts == nil {
				continue
			}
			season, _ := strconv.Atoi(parts[1])
			if season != episode/1000 {
				continue
			}
			sub := path.Join(dir, e.Name)
			if !under([]string{search.To}, sub) || e.Full != "" && e.Full != sub {
				continue
			}
			if seasonDir != "" {
				return match, errors.New("多个季目录对应同一季，请核对媒体库")
			}
			seasonDir = sub
		}
		if seasonDir != "" {
			season, err := d.List(ctx, seasonDir)
			if err != nil {
				return match, errors.New("整理后的季目录不可用")
			}
			if err = check(seasonDir, season, false); err != nil {
				return match, err
			}
		}
	}
	if match.name == "" {
		return match, errors.New("已定位作品，未找到大小和 SHA1 都一致的视频，请核对版本、目录和文件摘要")
	}
	return match, nil
}
