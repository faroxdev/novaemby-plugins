package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

func TestAutoSubtitlesFromStrictManifest(t *testing.T) {
	a, b := pairNodes(t)
	data := []byte("WEBVTT\n\n")
	src := &subtitleDrive{fixtureDrive: fixtureNode(t, a, b), data: data}
	dst := &subtitleDrive{fixtureDrive: fixtureNode(t, b, a), data: data}
	a.source, b.receiver = src, dst
	for _, n := range []*node{a, b} {
		n.cfg.prefs.VideoFormats = defaultVideoFormats + " flv"
		n.cfg.prefs.SubtitleFormats = defaultSubtitleFormats + " vtt"
	}
	f := Video{"Login: OVERLORD.flv", 3 << 30, file.SHA1}
	other := Video{"ZZZ.mkv", 1 << 30, file.SHA1}
	track := Video{"Login: OVERLORD.chs.vtt", int64(len(data)), fmt.Sprintf("%X", sha1.Sum(data))}
	dir := "/网盘/电影/星港来信 (2025)"
	src.tree[dir] = append(src.tree[dir][:0], fixtureEntry(f), fixtureEntry(other), fixtureEntry(track))
	grant := Policy{Shares: map[string]Share{"movie/11": {Dirs: []string{dir}, Digest: fingerprint([]Video{f, other})}}}
	if err := a.cfg.setPolicy("bob", grant); err != nil {
		t.Fatal(err)
	}
	if err := a.saveFriendPolicy("bob", url.Values{"policyKey": {a.policyKey("bob")}, "shareSubtitles": {"on"}, "extendedVerification": {"on"}}); err != nil {
		t.Fatal(err)
	}
	if err := b.saveFriendPolicy("alice", url.Values{"policyKey": {b.policyKey("alice")}, "receiveSubtitles": {"on"}}); err != nil {
		t.Fatal(err)
	}
	if err := a.cfg.loadProfile(); err != nil || a.cfg.policy("bob").VerificationMiB() != 4 || a.cfg.policy("bob").ReceiveSubtitles {
		t.Fatal(err)
	}
	a.own.streams = streamIndex{}
	local := filepath.Join(t.TempDir(), "movie.strm")
	if err := os.WriteFile(local, []byte(dir+"/"+f.Name), 0600); err != nil {
		t.Fatal(err)
	}
	stage := fileStage{profile: &a.cfg.prefs}
	stage.indexStream(&a.own, "movie/11", catalogItem{LibraryID: "7", Path: local})
	b.cfg.prefs.VideoFormats = defaultVideoFormats
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	if len(b.peers["alice"].Titles) != 0 || !b.peers["alice"].STRM {
		t.Fatal("empty STRM projection", b.status)
	}
	b.cfg.prefs.VideoFormats += " flv"
	b.fetchPeer(t.Context(), "alice", b.cfg.Peers["alice"])
	if len(b.peers["alice"].Titles) != 1 || !b.peers["alice"].Offers["movie/11"] {
		t.Fatal("custom extension missing", b.status)
	}
	preview, err := b.transferPlan(t.Context(), "movie/11", "alice", false)
	if err != nil {
		t.Fatal(err)
	}
	j := Job{Key: "auto", State: "执行中", Works: []Work{{Name: "OVERLORD", ID: "movie/11", Peer: "alice", QueueScope: preview.binding, Label: "待整理", Dir: "/网盘/收件箱"}}}
	w := &j.Works[0]
	if err := b.runWork(t.Context(), &j, w, new(int), map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	if len(w.Files) != 1 || w.Files[0].State != "已核验" || w.Files[0].Subtitles != "已补 1 个字幕" || dst.uploads != 1 || dst.calls != 2 || src.reads != 1 {
		t.Fatalf("%+v", w)
	}
	if w.Files[0].Pairing == "" {
		t.Fatal("new job not bound to pairing")
	}
	old := w.Files[0]
	old.Pairing = "previous"
	if result := b.syncSubtitles(t.Context(), *w, old, false); !result.Issue || !strings.Contains(result.Status, "配对") {
		t.Fatal(result)
	}
}

func TestCD2SubtitleBytes(t *testing.T) {
	data := []byte{0, 255, 2, 3, 0}
	track := Video{"A.sub", int64(len(data)), fmt.Sprintf("%X", sha1.Sum(data))}
	var n atomic.Int32
	mux := http.NewServeMux()
	mux.Handle(service+"StartRemoteUpload", connect.NewUnaryHandler(service+"StartRemoteUpload", func(_ context.Context, r *connect.Request[pb.Start]) (*connect.Response[pb.ID], error) {
		if r.Msg.Path != "/target/A.sub" || r.Msg.Size != uint64(len(data)) || r.Msg.Hashes[2] != track.SHA1 {
			t.Error("incorrect upload")
		}
		return connect.NewResponse(&pb.ID{Id: "sub"}), nil
	}))
	mux.Handle(service+"RemoteUploadChannel", connect.NewServerStreamHandler(service+"RemoteUploadChannel", func(_ context.Context, _ *connect.Request[pb.ID], s *connect.ServerStream[pb.Event]) error {
		for _, event := range []*pb.Event{{Id: "sub", Event: &pb.Event_Status{Status: &pb.Status{State: 3}}}, {Id: "sub", Event: &pb.Event_Read{Read: &pb.Read{Length: 3}}}, {Id: "sub", Event: &pb.Event_Read{Read: &pb.Read{Offset: 3, Length: 2}}}, {Id: "sub", Event: &pb.Event_Status{Status: &pb.Status{State: 5}}}} {
			if err := s.Send(event); err != nil {
				return err
			}
		}
		return nil
	}))
	mux.Handle(service+"RemoteReadData", connect.NewUnaryHandler(service+"RemoteReadData", func(_ context.Context, r *connect.Request[pb.ReadData]) (*connect.Response[pb.ReadAck], error) {
		m := r.Msg
		n.Add(1)
		if !bytes.Equal(m.Data, data[m.Offset:m.Offset+m.Length]) || !m.Last || m.Id != "sub" {
			t.Error("wrong subtitle bytes")
		}
		return connect.NewResponse(&pb.ReadAck{Success: true, Received: m.Length, Last: true}), nil
	}))
	srv := httptest.NewServer(mux)
	defer srv.Close()
	d := cd{Endpoint{srv.URL, "write"}, "test"}
	if err := d.upload(t.Context(), "/target/A.sub", track, nil, data); err != nil || n.Load() != 2 {
		t.Fatal(err, n.Load())
	}
	if err := d.upload(t.Context(), "/target/A.sub", track, nil, data[:4]); err == nil || n.Load() != 2 {
		t.Fatal("incomplete subtitle")
	}
}
func TestPerPeerVerificationPolicy(t *testing.T) {
	var s taskStore
	if err := s.open(filepath.Join(t.TempDir(), "tasks.db")); err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	q := verifyRequest{ID: "movie/11", File: Video{"one.mkv", 1 << 30, file.SHA1}, Length: verifyPrefix, chain: true}
	prefix, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{})
	if !ok {
		t.Fatal("default prefix")
	}
	q.Ticket = prefix
	q.Offset = 4 << 20
	q.Length = verifyPiece
	if _, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{}); ok {
		t.Fatal("legacy exceeded 1 MiB")
	}
	if _, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{ExtendedVerification: true}); !ok {
		t.Fatal("opt in")
	}
	q.Offset, q.Length, q.Ticket = 0, verifyPrefix, ""
	if _, ok := s.reservePiece(t.Context(), "old", "new", q, Policy{}); ok {
		t.Fatal("downgrade erased prior charges")
	}
	if _, ok := s.reservePiece(t.Context(), "other", "rev", q, Policy{}); !ok {
		t.Fatal("other peer was charged")
	}
}

func TestStrictStreams(t *testing.T) {
	p := Profile{}
	formats, err := normalizeFormats(" .MKV, .mp4 .mkv FLV")
	if err != nil || formats != "mkv mp4 flv" {
		t.Fatal(formats, err)
	}
	for _, raw := range []string{"../mp4", "mkv strm", "sh", "", "*.srt"} {
		if _, err := normalizeFormats(raw); err == nil {
			t.Error(raw)
		}
	}
	for _, target := range []string{"https://example.test/disk/one.iso?ext=.mkv", "/two.rm", "/disc.iso?ext=.mkv", "/data#title.mp4", "/a.mkv\n/b.mkv", "/a/../b.mp4", "/a.flv", "/missing", "/a/.mkv"} {
		if streamPath(target, p.Videos()) != "" {
			t.Error(target)
		}
	}
	if streamPath("https://example.test/a.FLV?token=123", formats) != "/a.FLV" {
		t.Fatal("custom extension")
	}
	dir := t.TempDir()
	stage := &fileStage{profile: &p}
	l := Library{streams: streamIndex{}, Titles: Book{}, Episodes: map[string][]int{"tv/7": {1001, 1002}}}
	add := func(id, local, target string, ep int) {
		l.Titles[id] = Title{id, id, 2025}
		if target != "" {
			if err := os.WriteFile(filepath.Join(dir, local), []byte(target), 0600); err != nil {
				t.Fatal(err)
			}
		}
		x := catalogItem{LibraryID: "7", Path: filepath.Join(dir, local), Season: 1, Episode: ep}
		if ep != 0 {
			x.SeriesID = "show"
		}
		stage.indexStream(&l, id, x)
	}
	add("movie/1", "one.STRM", "https://example.test/disk/Login%3A%20OVERLORD.mkv?auth=123", 0)
	add("movie/2", "two.strm", "/disk/two.iso", 0)
	add("movie/3", "three.strm", "/disk/three.rm", 0)
	add("movie/4", "four.mkv", "/disk/four.mkv", 0)
	add("movie/5", "five.strm", "", 0)
	add("movie/6", "six.strm", "/disk/noextension", 0)
	add("tv/7", "ep1.strm", "/disk/show.S01E01.webm", 1)
	add("tv/7", "ep2.strm", "/disk/show.S01E02.iso", 2)
	add("tv/7", "ep3.strm", "/disk/show.S01E03.mkv", 3)
	v := l.streamView(p.Videos(), Policy{Episodes: true}, fileAccess{})
	if !v.STRM || len(v.Titles) != 2 || v.Titles["movie/1"].ID == "" || !slices.Equal(v.Episodes["tv/7"], []int{1001}) {
		t.Fatalf("%+v", v)
	}
	if len(l.streamView("mp4", Policy{}, fileAccess{}).Titles) != 0 {
		t.Fatal("receiver's extensions ignored")
	}
}

type subtitleDrive struct {
	*fixtureDrive
	data           []byte
	reads, uploads int
}

func (d *subtitleDrive) readRange(ctx context.Context, name string, q verifyRequest, full bool) ([]byte, error) {
	d.reads++
	if !full || !strings.HasSuffix(name, "/"+q.File.Name) || q.Offset+q.Length > uint64(len(d.data)) {
		return nil, invalid
	}
	return d.data[q.Offset : q.Offset+q.Length], nil
}
func (d *subtitleDrive) upload(ctx context.Context, dest string, v Video, fetch pieceFetcher, b []byte) error {
	d.uploads++
	if fetch != nil || !bytes.Equal(b, d.data) {
		return invalid
	}
	return d.fixtureDrive.One(ctx, dest, v, nil)
}
func TestAuditAndRepairSubtitles(t *testing.T) {
	a, b := pairNodes(t)
	data := bytes.Repeat([]byte{0, 1, 3, 7, 255}, 230000)
	src := &subtitleDrive{fixtureDrive: fixtureNode(t, a, b), data: data}
	dst := &subtitleDrive{fixtureDrive: fixtureNode(t, b, a), data: data}
	a.source, b.receiver = src, dst
	video := Video{"Login: OVERLORD.mkv", 4 << 30, file.SHA1}
	track := Video{"Login: OVERLORD.zh-Hans.sup", int64(len(data)), fmt.Sprintf("%X", sha1.Sum(data))}
	dir := "/网盘/电影/星港来信 (2025)"
	src.tree[dir] = append(src.tree[dir][:0], fixtureEntry(video), fixtureEntry(track), fixtureEntry(Video{"Login: OVERLORD 2.srt", 1024, file.SHA1}), fixtureEntry(Video{"Other.srt", 10, file.SHA1}))
	grant := Policy{Shares: map[string]Share{"movie/11": {Dirs: []string{dir}, Digest: fingerprint([]Video{video})}}}
	save := func(n *node, name string, p Policy) {
		t.Helper()
		if err := n.cfg.setPolicy(name, p); err != nil {
			t.Fatal(err)
		}
	}
	save(a, "bob", grant)
	w := Work{ID: "movie/11", Peer: "alice", Label: "待整理", Dir: "/网盘/收件箱", Name: "OVERLORD"}
	f := TaskFile{Video: video, State: "已核验", Target: targetName(w.ID, video.Name)}
	if f.Target != "Login- OVERLORD {tmdb-11}.mkv" {
		t.Fatal(f.Target)
	}
	v := video
	v.Name = f.Target
	dst.tree[w.Dir] = append(dst.tree[w.Dir], fixtureEntry(v))
	w.Files = []TaskFile{f}
	j := Job{State: "已入库", Key: "first", Created: time.Now(), Works: []Work{w}}
	if err := b.tasks.update(j); err != nil {
		t.Fatal(err)
	}
	j.Key = "duplicate"
	if err := b.tasks.update(j); err != nil {
		t.Fatal(err)
	}
	audit := func() subtitleEntry {
		t.Helper()
		if err := b.startAudit(Mapping{}); err != nil {
			t.Fatal(err)
		}
		b.workers.Wait()
		if b.audit.done != 1 || len(b.audit.rows) != 1 {
			t.Fatal(b.audit.done, len(b.audit.rows))
		}
		return b.audit.rows[0]
	}
	if e := audit(); !e.Issue || !strings.Contains(e.Status, "未开启") {
		t.Fatal(e)
	}
	save(b, "alice", Policy{ReceiveSubtitles: true})
	if e := audit(); !e.Issue || !strings.Contains(e.Status, "未开放") {
		t.Fatal(e)
	}
	grant.ShareSubtitles = true
	save(a, "bob", grant)
	e := audit()
	if e.Missing != 1 || src.reads != 0 || dst.calls != 0 {
		t.Fatal(e, src.reads, dst.calls)
	}
	rr := httptest.NewRecorder()
	b.routes().ServeHTTP(rr, httptest.NewRequest("GET", "/tasks/subtitles?filter=missing", nil))
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), "补传字幕") {
		t.Fatalf("audit view %d", rr.Code)
	}
	src.tree[dir][1].Size++
	if got := b.repairSubtitle(t.Context(), e.RepairKey()); !strings.Contains(got, "已变化") || dst.calls != 0 || src.reads != 0 {
		t.Fatal(got)
	}
	src.tree[dir][1].Size--
	e = audit()
	if got := b.repairSubtitle(t.Context(), e.RepairKey()); got != "已补 1 个字幕" || src.reads != 2 || dst.calls != 1 || dst.uploads != 1 {
		t.Fatal(got, src.reads, dst.calls, dst.uploads)
	}
	if got := b.tasks.list[e.Job].Works[0].Files[0].Subtitles; got != "已补 1 个字幕" {
		t.Fatal(got)
	}
	if got := dst.tree[w.Dir][1].Name; got != "Login- OVERLORD {tmdb-11}.zh-Hans.sup" {
		t.Fatal(got)
	}
	if e := audit(); e.Issue || e.Missing != 0 || !strings.Contains(e.Status, "已齐") {
		t.Fatal(e)
	}
	dst.tree[w.Dir][1].Size++
	if e := audit(); !e.Issue || !strings.Contains(e.Status, "同名") {
		t.Fatal(e)
	}
	dst.tree[w.Dir] = dst.tree[w.Dir][:1]
	e = audit()
	grant.ShareSubtitles = false
	save(a, "bob", grant)
	if got := b.repairSubtitle(t.Context(), e.RepairKey()); !strings.Contains(got, "未开放") || dst.calls != 1 {
		t.Fatal(got)
	}
	grant.ShareSubtitles = true
	save(a, "bob", grant)
	src.data = bytes.Repeat([]byte{4}, len(data))
	if r := b.syncSubtitles(t.Context(), w, f, true); !r.Issue || !strings.Contains(r.Status, "SHA1") || dst.calls != 1 {
		t.Fatal(r)
	}
	dst.tree[w.Dir] = nil
	if e := audit(); !e.Issue || !strings.Contains(e.Status, "已移动") {
		t.Fatal(e)
	}
}
