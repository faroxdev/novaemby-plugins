package main

import (
	"context"
	"crypto/sha1"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type organizedHost struct {
	*testCatalog
	path   string
	detail *sdk.Item
}

func (h *organizedHost) MatchExternalItems(_ context.Context, queries []sdk.ExternalMatchQuery) (*sdk.ExternalMatchResponse, error) {
	q := queries[0]
	h.query = q
	r := sdk.ExternalMatchResult{Key: q.Key, Status: "matched", ItemID: "91"}
	r.Match = &sdk.ExternalMatchCandidate{LibraryID: "7", Type: q.Type, Path: h.path, ProviderIDs: map[string]string{"TMDB": q.TMDB}}
	switch h.bad {
	case "scope":
		r.Match.LibraryID = "9"
	case "conflict":
		r.Match.ProviderIDs["TMDB"] = "124"
	case "ambiguous", "unmatched":
		r.Status = h.bad
	}
	return &sdk.ExternalMatchResponse{Results: []sdk.ExternalMatchResult{r}}, nil
}
func (h *organizedHost) Item(_ context.Context, _ string) (*sdk.Item, error) { return h.detail, nil }

func TestAuditOrganizedMovie(t *testing.T) {
	a, b := pairNodes(t)
	data := []byte("1\n00:00:01,000 --> 00:00:02,000\n星港\n")
	src := &subtitleDrive{fixtureDrive: fixtureNode(t, a, b), data: data}
	dst := &subtitleDrive{fixtureDrive: fixtureNode(t, b, a), data: data}
	a.source, b.receiver = src, dst
	const source = "/网盘/电影/星港来信 (2025)"
	v := Video{"星港来信.2025.1080p.mkv", 2 << 30, file.SHA1}
	track := Video{"星港来信.2025.1080p.zh-CN.srt", int64(len(data)), fmt.Sprintf("%X", sha1.Sum(data))}
	src.tree[source] = append(src.tree[source], fixtureEntry(track))
	if err := a.cfg.setPolicy("bob", Policy{ShareSubtitles: true, Shares: map[string]Share{"movie/11": {Dirs: []string{source}, Digest: fingerprint([]Video{v})}}}); err != nil {
		t.Fatal(err)
	}
	if err := b.cfg.setPolicy("alice", Policy{ReceiveSubtitles: true}); err != nil {
		t.Fatal(err)
	}
	f := TaskFile{Video: v, State: "已核验", Target: targetName("movie/11", v.Name)}
	w := Work{ID: "movie/11", Peer: "alice", Name: "星港来信", Label: "待整理", Dir: "/网盘/收件箱", Files: []TaskFile{f}}
	if err := b.tasks.update(Job{Key: "arrived", State: "已入库", Created: time.Now(), Works: []Work{w}}); err != nil {
		t.Fatal(err)
	}
	const root = "/网盘/media/library"
	const folder = "/movies/动画/星港来信 (2025) {tmdb-11}"
	const current = "星港来信 (2025) - 1080p"
	h := &organizedHost{testCatalog: &testCatalog{}, path: "/strm/media/library" + folder + "/" + current + ".strm"}
	b.hostCatalog = sdkCatalog{h}
	v.Name = current + ".mkv"
	post := func(args url.Values) string {
		t.Helper()
		req := httptest.NewRequest("POST", "/tasks/subtitles", strings.NewReader(args.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("HX-Request", "true")
		rr := httptest.NewRecorder()
		b.routes().ServeHTTP(rr, req)
		if rr.Code != 200 {
			t.Fatal(rr.Code)
		}
		b.workers.Wait()
		return rr.Body.String()
	}
	audit := func(to string) subtitleEntry {
		t.Helper()
		post(url.Values{"op": {"start"}, "to": {to}})
		if b.audit.done != 1 {
			t.Fatal(b.audit.done)
		}
		return b.audit.rows[0]
	}
	dst.tree[w.Dir] = []*pb.Entry{fixtureEntry(v)}
	if r := b.syncSubtitles(t.Context(), w, f, true); !r.Issue || dst.uploads != 0 {
		t.Fatal("auto followed renamed video", r)
	}
	if e := audit(""); e.Missing != 1 || e.Location != path.Join(w.Dir, v.Name) || h.query.Key != "" {
		t.Fatal(e)
	}
	dst.tree[w.Dir] = nil
	dir := root + folder
	dst.tree[dir] = []*pb.Entry{fixtureEntry(v)}
	if e := audit(""); !e.Issue || h.query.Key != "" {
		t.Fatal(e)
	}
	e := audit(root)
	if e.Issue || e.Location != path.Join(dir, v.Name) || !slices.Equal(e.Names, []string{current + ".zh-CN.srt"}) || src.reads != 0 || dst.uploads != 0 {
		t.Fatal(e)
	}
	if h.query.TMDB != "11" || h.query.Type != "Movie" || !slices.Equal(h.query.LibraryIDs, []string{"7"}) {
		t.Fatal(h.query)
	}
	rr := httptest.NewRecorder()
	b.routes().ServeHTTP(rr, httptest.NewRequest("GET", "/tasks/subtitles?filter=missing", nil))
	for _, s := range []string{e.Location, e.RepairKey(), root, "data-pick=\"write\""} {
		if !strings.Contains(rr.Body.String(), s) {
			t.Fatalf("missing audit field %q", s)
		}
	}
	// A second move between viewing and confirming must not redirect a repair.
	h.path = "/strm/media/library/movies/新位置/" + current + ".strm"
	next := root + "/movies/新位置"
	dst.tree[next], dst.tree[dir] = dst.tree[dir], nil
	if got := b.repairSubtitle(t.Context(), e.RepairKey()); !strings.Contains(got, "已变化") || src.reads != 0 || dst.uploads != 0 {
		t.Fatal(got)
	}
	newEntry := audit(root)
	if newEntry.Missing != 1 || newEntry.RepairKey() == e.RepairKey() {
		t.Fatal(newEntry)
	}
	if got := b.repairSubtitle(t.Context(), e.RepairKey()); !strings.Contains(got, "请先") || dst.uploads != 0 {
		t.Fatal(got)
	}
	got := post(url.Values{"op": {"repair"}, "key": {newEntry.RepairKey()}, "to": {"/other"}})
	if !strings.Contains(got, "已补 1 个字幕") || dst.uploads != 1 || len(dst.tree[next]) != 2 || dst.tree[next][1].Name != current+".zh-CN.srt" {
		t.Fatal(got)
	}
	if original := b.tasks.list["arrived"].Works[0]; original.Dir != w.Dir || original.Files[0].Target != f.Target {
		t.Fatal("changed receipt", original)
	}
	dst.tree[next][1].Name = current + ".srt"
	if e := audit(root); e.Issue || !strings.Contains(e.Status, "已齐") {
		t.Fatal(e)
	}
	dst.tree[next][1].Name = "另一部影片.srt"
	if e := audit(root); e.Missing != 1 {
		t.Fatal(e)
	}
	b.receiverVersion = "different"
	if got := b.repairSubtitle(t.Context(), b.audit.rows[0].RepairKey()); !strings.Contains(got, "已变化") || dst.uploads != 1 {
		t.Fatal(got)
	}
}

func TestOrganizedSubtitleScope(t *testing.T) {
	a, b := pairNodes(t)
	dst := fixtureNode(t, b, a)
	const root = "/盘/媒体库"
	const dir = root + "/电影/示例"
	h := &organizedHost{testCatalog: &testCatalog{}, path: "/strm/library/电影/示例/a.strm"}
	b.hostCatalog = sdkCatalog{h}
	s := subtitleSearch{Mapping: Mapping{From: "/strm/library", To: root}, catalog: b.binding(localSource)}
	for _, local := range []string{"/strm/library2/a", "/strm/library/../a", "/strm/other/a"} {
		if s.mapped(local) != "" {
			t.Fatal(local)
		}
	}
	for _, m := range []Mapping{{From: "/strm"}, {To: "relative"}, {To: "/dir/../other"}, {To: root, From: "/a/b/"}} {
		if err := b.startAudit(m); err == nil || !strings.Contains(err.Error(), "绝对目录") {
			t.Fatal(m, err)
		}
	}
	w := Work{ID: "movie/11"}
	f := TaskFile{Video: Video{"original.mkv", 12345, file.SHA1}}
	v := Video{"moved.mkv", f.Size, f.SHA1}
	locate := func(want string) {
		t.Helper()
		m, err := b.locateSubtitleVideo(t.Context(), dst, w, f, f.Name, defaultVideoFormats, false, &s)
		if want == "" && err == nil || want != "" && (err != nil || m.dir != want || m.name != v.Name) {
			t.Fatal(m, err)
		}
	}
	dst.tree[dir] = []*pb.Entry{fixtureEntry(v)}
	locate(dir)
	for _, bad := range []string{"scope", "conflict", "ambiguous", "unmatched"} {
		h.bad = bad
		locate("")
	}
	h.bad = ""
	h.detail = &sdk.Item{ID: "91", LibraryID: "7", Path: h.path, Type: "Movie"}
	h.path = ""
	locate(dir)
	h.detail.LibraryID = "8"
	locate("")
	h.path = h.detail.Path
	for _, bad := range []Video{{"a.mkv", f.Size + 1, f.SHA1}, {"a.mkv", f.Size, strings.Repeat("F", 40)}, {"a.iso", f.Size, f.SHA1}, {"../other.mkv", f.Size, f.SHA1}} {
		dst.tree[dir] = []*pb.Entry{fixtureEntry(bad)}
		locate("")
	}
	dst.tree[dir] = []*pb.Entry{fixtureEntry(v)}
	dst.tree[dir][0].Full = "/other/" + v.Name
	locate("")
	dst.tree[dir] = []*pb.Entry{fixtureEntry(v), fixtureEntry(Video{"copy.mkv", v.Size, v.SHA1})}
	locate("")
	dst.tree[dir] = dst.tree[dir][:1]
	// Local STRM pointers never require fetching a URL or sending its query.
	h.path = path.Join(t.TempDir(), "a.strm")
	s.From = ""
	if err := os.WriteFile(h.path, []byte("https://invalid.example"+dir+"/a.mkv?key=test"), 0600); err != nil {
		t.Fatal(err)
	}
	locate(dir)
	if err := os.WriteFile(h.path, []byte("/盘/媒体库2/电影/示例/a.mkv"), 0600); err != nil {
		t.Fatal(err)
	}
	locate("")
	h.path = "/strm/媒体库/剧集/示例"
	w.ID = "tv/30"
	f.Name = "示例.S02E03.mkv"
	const series = root + "/剧集/示例"
	const season = series + "/Season 02"
	dst.tree[series] = []*pb.Entry{{Name: "Season 01", Directory: true}, {Name: "Season 02", FileType: 0}}
	v.Name = "示例 (2024) - S02E03.mkv"
	dst.tree[season] = []*pb.Entry{fixtureEntry(v)}
	locate(season)
	dst.tree[season][0].Name = "示例 - S02E04.mkv"
	locate("")
}
