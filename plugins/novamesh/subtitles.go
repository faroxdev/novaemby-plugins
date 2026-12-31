package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
)

const maxSubtitle = 32 << 20
const maxTracks = 16

type subtitleRequest struct {
	ID          string
	File, Track Video
	Offset      int64
}
type subtitleReader interface {
	readRange(context.Context, string, verifyRequest, bool) ([]byte, error)
}
type subtitleWriter interface {
	upload(context.Context, string, Video, pieceFetcher, []byte) error
}

var subtitleLabels = regexp.MustCompile(`(?i)^([. _-](?:[a-z]{2,3}|hans|hant|forced|default|signs|commentary|english|chinese|简体|繁体|中文|简中|繁中|中英|双语|简英|繁英)){0,5}$`)

func stem(name string) string { return strings.TrimSuffix(name, path.Ext(name)) }
func subtitleTarget(source, dest, name, formats string) string {
	if !validMediaName(name) || !allows(formats, name) {
		return ""
	}
	base := stem(source)
	if len(stem(name)) < len(base) || !strings.EqualFold(stem(name)[:len(base)], base) {
		return ""
	}
	suffix := stem(name)[len(base):]
	if !subtitleLabels.MatchString(suffix) {
		return ""
	}
	out := stem(dest) + suffix + path.Ext(name)
	if !validMediaName(out) || strings.Contains(out, ":") {
		return ""
	}
	return out
}
func serveSubtitles(w http.ResponseWriter, r *http.Request, d DirectoryReader, q subtitleRequest, video, formats string, authorized func() bool) {
	if video == "" || !authorized() {
		http.NotFound(w, r)
		return
	}
	dir := path.Dir(video)
	list, err := d.List(r.Context(), dir)
	if err != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	tracks := []Video{}
	for _, e := range list {
		if e == nil || e.Directory || e.Forbidden || e.FileType != 1 || e.Full != "" && e.Full != path.Join(dir, e.Name) || subtitleTarget(q.File.Name, strings.ReplaceAll(q.File.Name, ":", "-"), e.Name, formats) == "" {
			continue
		}
		t := Video{e.Name, e.Size, strings.ToUpper(e.Hashes[2])}
		if t.Size <= 0 || t.Size > maxSubtitle || !hashRE.MatchString(t.SHA1) || len(tracks) >= maxTracks {
			http.Error(w, "unsupported subtitle metadata", 422)
			return
		}
		tracks = append(tracks, t)
	}
	if !authorized() {
		http.NotFound(w, r)
		return
	}
	if q.Track == (Video{}) {
		ordered(tracks)
		json.NewEncoder(w).Encode(tracks)
		return
	}
	reader, ok := d.(subtitleReader)
	if !ok || !slices.Contains(tracks, q.Track) || q.Offset < 0 || q.Offset >= q.Track.Size || q.Offset%verifyPiece != 0 {
		http.NotFound(w, r)
		return
	}
	size := min(verifyPiece, q.Track.Size-q.Offset)
	data, err := reader.readRange(r.Context(), path.Join(dir, q.Track.Name), verifyRequest{File: q.Track, Offset: uint64(q.Offset), Length: uint64(size)}, true)
	if err != nil || int64(len(data)) != size {
		http.Error(w, "unavailable", 502)
		return
	}
	if !authorized() {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(data)
}

func fetchSubtitles(ctx context.Context, p *Peer, q subtitleRequest) ([]byte, error) {
	body, err := json.Marshal(q)
	if err != nil {
		return nil, invalid
	}
	req, err := http.NewRequestWithContext(ctx, "POST", p.URL+"/v1/subtitles", bytes.NewReader(body))
	if err != nil {
		return nil, invalid
	}
	setPeerToken(req, p.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	res, err := client.Do(req)
	if err != nil {
		return nil, errors.New("无法连接字幕来源")
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 200:
	case 422:
		return nil, errors.New("字幕数量、大小或 SHA1 无法核对")
	case 403, 404:
		return nil, errors.New("好友未开放字幕、原视频已变或版本不支持")
	default:
		return nil, errors.New("好友暂时无法提供字幕")
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, verifyPiece+1))
	if err != nil || len(data) > verifyPiece {
		return nil, invalid
	}
	return data, nil
}

type subtitleResult struct {
	Location string
	Status   string
	Names    []string
	seal     string
	Missing  int
	Issue    bool
}

func hasLocalSubtitle(files map[string]Video, target string, track Video, formats string) bool {
	for _, file := range files {
		if file.Size == track.Size && file.SHA1 == track.SHA1 && strings.EqualFold(path.Ext(file.Name), path.Ext(track.Name)) && subtitleTarget(target, target, file.Name, formats) != "" {
			return true
		}
	}
	return false
}

func subIssue(msg string) subtitleResult { return subtitleResult{Status: msg, Issue: true} }

// The local job selects both the peer and the video. Never accept a peer's
// destination path or write a track when the original video cannot be verified.
func (n *node) syncSubtitles(ctx context.Context, work Work, f TaskFile, write bool) subtitleResult {
	return n.syncSubtitleSet(ctx, work, f, write, "", nil)
}
func (n *node) syncSubtitleSet(ctx context.Context, work Work, f TaskFile, write bool, expected string, search *subtitleSearch) (result subtitleResult) {
	name := f.Peer
	if name == "" {
		name = work.Peer
	}
	n.mu.RLock()
	p := n.cfg.Peers[name]
	d := n.receiver
	version := n.receiverVersion
	formats := n.cfg.prefs.Subtitles()
	videos := n.cfg.prefs.Videos()
	original := n.cfg.Destinations[work.Label] == work.Dir
	enabled := n.cfg.policy(name).ReceiveSubtitles
	n.mu.RUnlock()
	valid := func() bool {
		n.mu.RLock()
		defer n.mu.RUnlock()
		if search != nil && (search.receiver != n.receiverVersion || search.catalog != n.binding(localSource)) {
			return false
		}
		if p == nil || p.URL == "" || p != n.cfg.Peers[name] || version != n.receiverVersion || !n.cfg.policy(name).ReceiveSubtitles {
			return false
		}
		if n.cfg.prefs.Subtitles() != formats || n.cfg.prefs.Videos() != videos {
			return false
		}
		if original {
			return n.cfg.Destinations[work.Label] == work.Dir
		}
		return search != nil && search.To != ""
	}
	if p == nil || p.URL == "" || f.Pairing != "" && f.Pairing != policyID(name, p) {
		return subIssue("原好友配对已变化")
	}
	if !enabled {
		return subIssue("未开启接收此好友的字幕")
	}
	if !valid() || d == nil {
		return subIssue("接收连接或原接收目录已变化")
	}
	if f.State != "已核验" || !validID.MatchString(work.ID) || !browseDir(work.Dir) || !validMediaName(f.Name) || f.Size <= 0 || !hashRE.MatchString(f.SHA1) {
		return subIssue("视频未核验")
	}
	target := f.Target
	if target == "" {
		target = f.Name
	}
	if !validMediaName(target) || strings.Contains(target, ":") {
		return subIssue("原文件名无法确认")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	location, err := n.locateSubtitleVideo(ctx, d, work, f, target, videos, original, search)
	if err != nil {
		return subIssue(err.Error())
	}
	dir, existing := location.dir, location.files
	target = location.name
	if search != nil {
		defer func() { result.Location = path.Join(dir, target) }()
	}
	q := subtitleRequest{ID: work.ID, File: f.Video}
	if !valid() {
		return subIssue("接收授权已变更")
	}
	raw, err := fetchSubtitles(ctx, p, q)
	if err != nil {
		return subIssue(err.Error())
	}
	var tracks []Video
	if !valid() {
		return subIssue("接收授权已变更")
	}
	if json.Unmarshal(raw, &tracks) != nil || tracks == nil || len(tracks) > maxTracks {
		return subIssue("无法核对字幕清单")
	}
	type item struct {
		Src  Video
		Dest string
	}
	var missing []item
	seen := map[string]bool{}
	total := int64(0)
	for _, t := range tracks {
		dest := subtitleTarget(f.Name, target, t.Name, formats)
		if dest == "" {
			continue
		}
		k := foldedName(dest)
		if seen[k] || !hashRE.MatchString(t.SHA1) || t.Size <= 0 || t.Size > maxSubtitle {
			return subIssue("字幕清单重复或不完整")
		}
		seen[k] = true
		if same, ok := existing[k]; ok {
			if same.Size != t.Size || same.SHA1 != t.SHA1 {
				return subIssue("同名字幕内容不同，已保留原文件")
			}
			continue
		}
		// An organizer can normalize .zh-CN.srt to .srt. The subtitle
		// must still be attached to this video and have identical bytes.
		if search != nil && hasLocalSubtitle(existing, target, t, formats) {
			continue
		}
		total += t.Size
		missing = append(missing, item{t, dest})
	}
	if len(seen) == 0 {
		return subtitleResult{Status: "来源无双方允许的匹配字幕"}
	}
	if len(missing) == 0 {
		return subtitleResult{Status: fmt.Sprintf("字幕已齐 · %d 个", len(seen))}
	}
	seal := fingerprint([]any{policyID(name, p), version, search, dir, target, f.Video, missing})
	if expected != "" && expected != seal {
		return subIssue("视频位置、待补字幕或授权已变化，请重新核对")
	}
	if !write {
		var names []string
		for _, m := range missing {
			names = append(names, m.Dest)
		}
		return subtitleResult{Status: fmt.Sprintf("缺 %d 个字幕", len(missing)), Missing: len(missing), Names: names, seal: seal}
	}
	writer, ok := d.(subtitleWriter)
	if !ok || total > 64<<20 {
		return subIssue("字幕超过 64 MiB 或接收端不支持")
	}
	for _, m := range missing {
		q.Track = m.Src
		data := make([]byte, 0, m.Src.Size)
		for q.Offset = 0; q.Offset < m.Src.Size; q.Offset += verifyPiece {
			if !valid() {
				return subIssue("接收授权已变更")
			}
			part, e := fetchSubtitles(ctx, p, q)
			if e != nil || int64(len(part)) != min(verifyPiece, m.Src.Size-q.Offset) {
				return subIssue("读取字幕失败，请重新核对")
			}
			data = append(data, part...)
		}
		if fmt.Sprintf("%X", sha1.Sum(data)) != m.Src.SHA1 {
			return subIssue("字幕 SHA1 不符，未写入")
		}
		fresh, e := d.List(ctx, dir)
		if e != nil {
			return subIssue("无法重新核对接收目录")
		}
		files := subtitleFiles(dir, fresh)
		if _, taken := files[foldedName(m.Dest)]; taken {
			return subIssue("目标已有同名项，已跳过")
		}
		if search != nil && hasLocalSubtitle(files, target, m.Src, formats) {
			return subIssue("目标已有相同字幕，请重新核对")
		}
		video := files[foldedName(target)]
		present := video.Name == target && video.Size == f.Size && video.SHA1 == f.SHA1
		if !valid() || !present || ctx.Err() != nil {
			return subIssue("授权或原视频已变化")
		}
		if writer.upload(ctx, path.Join(dir, m.Dest), m.Src, nil, data) != nil || checkTarget(ctx, d, dir, m.Dest, m.Src) != nil {
			return subIssue("字幕写入未确认，请核对接收目录")
		}
	}
	return subtitleResult{Status: fmt.Sprintf("已补 %d 个字幕", len(missing))}
}
