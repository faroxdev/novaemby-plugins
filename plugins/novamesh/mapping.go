package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"time"
)

func mapDir(p Profile, local string) string {
	if !browseDir(local) {
		return ""
	}
	best, out := -1, ""
	for _, m := range p.Rules {
		if (local == m.From || strings.HasPrefix(local, m.From+"/")) && len(m.From) > best {
			best = len(m.From)
			out = path.Join(m.To, strings.TrimPrefix(local, m.From))
		}
	}
	if best < 0 {
		out = local
	}
	if !under(p.Roots, out) {
		return ""
	}
	return out
}
func suggestedDirs(p Profile, dirs []string) []string {
	var all, out []string
	for _, d := range dirs {
		if v := mapDir(p, d); v != "" && !slices.Contains(all, v) {
			all = append(all, v)
		}
	}
	for _, d := range all {
		if !slices.ContainsFunc(all, func(x string) bool { return x != d && (d == "/" || strings.HasPrefix(x, d+"/")) }) {
			out = append(out, d)
		}
	}
	slices.Sort(out)
	return out
}

// Select a sample from the local catalog in memory. Prefer a movie folder
// sharing a path component with a saved root, then a season over a series.
type anchor struct{ id, dir string }

func sampleAnchor(l Library, roots []string) anchor {
	var best anchor
	bestScore := -1
	for id, dirs := range l.paths {
		for _, dir := range dirs {
			if !browseDir(dir) || dir == "/" || l.Titles[id].Name == "" {
				continue
			}
			score := 0
			if strings.HasPrefix(id, "movie/") {
				score = 2
			} else if strings.HasPrefix(strings.ToLower(path.Base(dir)), "season ") {
				score = 1
			}
			for _, root := range roots {
				if strings.Contains(dir, "/"+path.Base(root)+"/") {
					score += 4
					break
				}
			}
			if score > bestScore || score == bestScore && (id < best.id || id == best.id && dir < best.dir) {
				best, bestScore = anchor{id, dir}, score
			}
		}
	}
	return best
}

// Only the plugin's local SDK catalog can supply this path. Never open a
// browser-provided path, follow a STRM link, fetch a URL, or read media.
func sampleSTRM(dir string) string { return sampleStream(dir, defaultVideoFormats) }
func sampleStream(dir, formats string) string {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return ""
	}
	defer root.Close()
	folder, err := root.Open(".")
	if err != nil {
		return ""
	}
	defer folder.Close()
	entries, _ := folder.ReadDir(64)
	for _, e := range entries {
		if !strings.EqualFold(path.Ext(e.Name()), ".strm") || !e.Type().IsRegular() {
			continue
		}
		if p := readStreamPath(root, e.Name(), formats); p != "" {
			return p
		}
	}
	return ""
}

func readSTRM(root *os.Root, name string) string {
	return readStreamPath(root, name, defaultVideoFormats)
}
func readStreamPath(root *os.Root, name, formats string) string {
	const limit = 8192
	info, err := root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return ""
	}
	f, err := root.Open(name)
	if err != nil {
		return ""
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		return ""
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) > limit {
		return ""
	}
	return streamPath(string(b), formats)
}

func videoPath(raw string) string { return streamPath(raw, defaultVideoFormats) }
func streamPath(raw, formats string) string {
	line := strings.TrimSpace(strings.TrimPrefix(raw, "\ufeff"))
	if strings.ContainsAny(line, "\x00\r\n") {
		return ""
	}
	if strings.HasPrefix(line, "/") {
		// Some local pointers also append playback parameters.
		if i := strings.IndexAny(line, "?#"); i >= 0 {
			line = line[:i]
		}
	} else {
		u, err := url.Parse(line)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" {
			return ""
		}
		// Drop credentials, host and query parameters before matching paths.
		line = u.Path
	}
	if !browseDir(line) || !allows(formats, line) || !validMediaName(path.Base(line)) {
		return ""
	}
	return line
}

// A mount or reverse proxy can prepend extra path segments. Only a complete
// root component is eligible. Two different matches are not enough to choose.
func driveDir(target string, roots []string) string {
	dir := path.Dir(target)
	if slices.Contains(roots, "/") {
		return dir
	}
	var hit string
	for i, ch := range dir {
		if ch != '/' || !under(roots, dir[i:]) {
			continue
		}
		if hit != "" {
			return ""
		}
		hit = dir[i:]
	}
	return hit
}

// With a key rooted at a subfolder, the STRM still often contains the
// original mount prefix. Trust an explicit mapping to / for the directory,
// require the same relative suffix, and match only the target basename.
func targetMatches(p Profile, local, target, dir string) bool {
	if driveDir(target, p.Roots) == dir {
		return true
	}
	if !slices.Contains(p.Roots, "/") {
		return false
	}
	for _, m := range p.Rules {
		if m.To == "/" && (m.From == local || strings.HasPrefix(local, m.From+"/")) && path.Join("/", strings.TrimPrefix(local, m.From)) == dir {
			return dir == "/" || strings.HasSuffix(path.Dir(target), dir)
		}
	}
	return false
}

type Suggestion struct {
	Mapping
	Example string
	STRM    bool
	Saved   bool
}

func infer(ctx context.Context, d DirectoryReader, p Profile, l Library) (Suggestion, error) {
	a := sampleAnchor(l, p.Roots)
	if a.dir == "" {
		return Suggestion{}, errors.New("没有可用的作品目录，请在「补库」页刷新清单")
	}
	var remote string
	target := sampleStream(a.dir, p.Videos())
	if target != "" {
		remote = driveDir(target, p.Roots)
		if mapped := mapDir(p, a.dir); mapped != "" && targetMatches(p, a.dir, target, mapped) {
			remote = mapped
		}
		if remote == "" {
			return Suggestion{}, errors.New("样本 STRM 无法唯一匹配已保存的分享目录，请核对目录或手动填写")
		}
	} else {
		// Installations without a readable STRM can
		// still verify a matching folder name without walking the drive.
		remote, _ = probeDir(Profile{Roots: p.Roots}, a.dir)
		if remote == "" {
			return Suggestion{}, errors.New("样本路径无法匹配分享目录，请手动填写这组路径")
		}
	}
	if err := ctx.Err(); err != nil {
		return Suggestion{}, err
	}
	entries, err := d.List(ctx, remote)
	if err != nil {
		return Suggestion{}, err
	}
	for _, x := range entries {
		if x == nil || x.Forbidden || x.Directory || x.FileType != 1 || !allows(p.Videos(), x.Name) || path.Base(x.Name) != x.Name || x.Full != "" && x.Full != path.Join(remote, x.Name) {
			continue
		}
		if target != "" && path.Base(target) != x.Name {
			continue
		}
		from, to := a.dir, remote
		for path.Base(from) == path.Base(to) && path.Dir(from) != "/" && under(p.Roots, path.Dir(to)) {
			from, to = path.Dir(from), path.Dir(to)
		}
		m := Mapping{From: from, To: to}
		return Suggestion{Mapping: m, Example: l.Titles[a.id].Name, STRM: target != "", Saved: slices.Contains(p.Rules, m)}, nil
	}
	return Suggestion{}, errors.New("未在对应目录中确认样本视频，请核对分享目录或手动填写")
}

func (n *node) infer(w http.ResponseWriter, r *http.Request) {
	n.mu.RLock()
	d, l, p := n.source, n.own, n.cfg.prefs
	n.mu.RUnlock()
	if d == nil {
		result(w, "请先在插件设置中保存 CD2 分享密钥。")
		return
	}
	if len(p.Roots) == 0 {
		result(w, "请先选择分享目录并点击「保存目录设置」。")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 192<<10)
	if err := r.ParseForm(); err != nil {
		result(w, "无法读取目录设置，请检查输入后重试。")
		return
	}
	if roots, ok := r.PostForm["root"]; ok {
		var selected []string
		for _, root := range roots {
			if dir := strings.TrimSpace(root); dir != "" {
				selected = append(selected, dir)
			}
		}
		if !slices.Equal(selected, p.Roots) {
			result(w, "分享目录已更改，请先保存目录设置。")
			return
		}
	}
	if !n.mappingProbe.TryLock() {
		result(w, "上一次查找还未结束，请稍后再试。")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	// Filesystem operations on a stalled network mount can outlive the
	// request. Keep one worker at most and let the UI recover on deadline.
	type outcome struct {
		row Suggestion
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		defer n.mappingProbe.Unlock()
		row, err := infer(ctx, d, p, l)
		done <- outcome{row, err}
	}()
	select {
	case res := <-done:
		if ctx.Err() == nil {
			if res.err != nil {
				result(w, res.err.Error())
				return
			}
			render(w, "suggestions", res.row)
			return
		}
	case <-ctx.Done():
	}
	result(w, "查找超时，请检查本机挂载和 CD2 连接，或手动填写路径。")
}
