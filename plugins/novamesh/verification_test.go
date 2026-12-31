package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"connectrpc.com/connect"
	"github.com/Mzxya/novaemby-plugins/sdk"
	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type verifyingDrive struct {
	*fixtureDrive
	paths  []string
	onRead func()
}

func (d *verifyingDrive) readPiece(_ context.Context, path string, q verifyRequest) ([]byte, error) {
	d.paths = append(d.paths, path)
	if d.onRead != nil {
		d.onRead()
	}
	return bytes.Repeat([]byte{42}, int(q.Length)), nil
}

func TestVerificationNeedsCurrentGrant(t *testing.T) {
	a, _, drive := sharingApp(t)
	n := a.n
	d := &verifyingDrive{fixtureDrive: drive}
	n.source = d
	f := Video{"one.mkv", 4 << 30, file.SHA1}
	for _, e := range drive.tree["/"] {
		e.Size = f.Size
	}
	req := verifyRequest{File: f, ID: "movie/11", Length: verifyPrefix}
	call := func(who string, q verifyRequest, want int) *sdk.Response {
		t.Helper()
		body, _ := json.Marshal(q)
		header := http.Header{}
		if who != "" {
			header.Set("X-NovaMesh-Token", n.cfg.Peers[who].grant)
		}
		res := a.serve(nil, &sdk.Request{Context: t.Context(), Path: meshPath + "/v1/verify", Method: "POST", Header: header, Body: body})
		if res.Status != want {
			t.Fatalf("status %d want %d", res.Status, want)
		}
		if want == 200 {
			if res.Header.Get("Content-Type") != "application/octet-stream" || res.Header.Get("Cache-Control") != "no-store" || !bytes.Equal(res.Body, bytes.Repeat([]byte{42}, int(q.Length))) {
				t.Fatal("wrong verification response")
			}
		} else if len(res.Body) > 128 || res.Header.Get(verifyHeader) != "" {
			t.Fatal("rejected request leaked data")
		}
		return res
	}
	call("", req, 401)
	call("bob", req, 404)
	grant := url.Values{"peer": {"bob"}, "policyKey": {n.policyKey("bob")}, "fileLibrary": {"films"}}
	if adminRequest(t, a, "/share/policy", grant).Header.Get("HX-Refresh") != "true" {
		t.Fatal("grant")
	}
	waitForCatalog(t, n)
	call("carol", req, 404)
	for _, name := range []string{"private.mp4", "unrelated.mp4", "new.mp4"} {
		bad := req
		bad.File.Name = name
		call("bob", bad, 404)
	}
	bad := req
	bad.File.SHA1 = strings.Repeat("B", 40)
	call("bob", bad, 404)
	bad = req
	bad.File.Size++
	call("bob", bad, 404)
	bad = req
	bad.ID = "movie/22"
	call("bob", bad, 404)
	bad = req
	bad.File.Name = "../one.mkv"
	call("bob", bad, 400)
	bad = req
	bad.Offset = 1
	call("bob", bad, 400)
	bad = req
	bad.Length = verifyLimit
	call("bob", bad, 400)
	bad = req
	bad.Offset = ^uint64(0)
	bad.Ticket = key()
	call("bob", bad, 400)
	bad = req
	bad.File.Size = verifyPiece
	call("bob", bad, 400)
	n.cfg.CD2Read.token = key()
	call("bob", req, 404)
	n.cfg.CD2Read.token = ""
	if len(d.paths) != 0 {
		t.Fatal("unapproved read")
	}
	resp := call("bob", req, 200)
	second := verifyRequest{ID: req.ID, File: f, Ticket: resp.Header.Get(verifyHeader), Offset: 96 << 20, Length: 192 << 10}
	if !validKey(second.Ticket) {
		t.Fatal("missing ticket")
	}
	bad = second
	bad.Ticket = key()
	call("bob", bad, 429)
	bad = second
	bad.File.Name = "one.4K.mp4"
	call("bob", bad, 429)
	bad = second
	bad.Length = verifyLimit - verifyPrefix + 1
	call("bob", bad, 400)
	bad = second
	bad.Offset = uint64(f.Size) - second.Length + 1
	call("bob", bad, 400)
	if call("bob", second, 200).Header.Get(verifyHeader) != "" {
		t.Fatal("third read enabled")
	}
	call("bob", second, 429)
	if len(d.paths) != 2 || d.paths[0] != "/one.mkv" || d.paths[1] != "/one.mkv" {
		t.Fatal(d.paths)
	}
	// A revoked grant must also block a response in flight.
	d.onRead = func() {
		if err := n.cfg.setPolicy("bob", Policy{}); err != nil {
			t.Fatal(err)
		}
	}
	call("bob", req, 404)
	call("bob", req, 404)
	if len(d.paths) != 3 {
		t.Fatal("revoked access")
	}
	// Legacy individual grants use the reviewed snapshot, not the entire library.
	d.onRead = nil
	drive.tree["/allowed"] = []*pb.Entry{fixtureEntry(f)}
	if err := n.cfg.setPolicy("bob", Policy{Shares: map[string]Share{req.ID: {Dirs: []string{"/allowed"}, Digest: fingerprint([]Video{f})}}}); err != nil {
		t.Fatal(err)
	}
	second.Ticket = call("bob", req, 200).Header.Get(verifyHeader)
	if d.paths[3] != "/allowed/one.mkv" {
		t.Fatal(d.paths)
	}
	drive.tree["/allowed"][0].Size++
	call("bob", second, 503)
}

func TestVerificationBudget(t *testing.T) {
	var s taskStore
	db := filepath.Join(t.TempDir(), "usage.db")
	if err := s.open(db); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.db.Close() })
	q := verifyRequest{File: Video{"one.mkv", 3 << 30, file.SHA1}, ID: "movie/1", Length: verifyPrefix}
	extended := Policy{ExtendedVerification: true}
	ticket, ok := s.reservePiece(t.Context(), "pair", "rev", q, extended)
	if !ok {
		t.Fatal("initial reservation")
	}
	second := q
	second.Ticket = ticket
	second.Offset = 1 << 30
	second.Length = verifyPiece
	if _, ok := s.reservePiece(t.Context(), "pair", "rev2", second, extended); ok {
		t.Fatal("stale authorization")
	}
	if _, ok := s.reservePiece(t.Context(), "other", "rev", second, extended); ok {
		t.Fatal("cross-peer ticket")
	}
	var wg sync.WaitGroup
	var allowed atomic.Int32
	for range 10 {
		wg.Go(func() {
			if _, ok := s.reservePiece(t.Context(), "pair", "rev", second, extended); ok {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if allowed.Load() != 1 {
		t.Fatalf("accepted %d replies", allowed.Load())
	}
	s.db.Close()
	if err := s.open(db); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		ticket, ok = s.reservePiece(t.Context(), "pair", "rev", q, extended)
		if !ok {
			t.Fatal("prefix overcharged")
		}
		second.Ticket = ticket
		if i == 2 {
			second.Length = verifyPiece - 4*verifyPrefix
		}
		if _, ok = s.reservePiece(t.Context(), "pair", "rev", second, extended); !ok {
			t.Fatal("range overcharged")
		}
	}
	q.File.Name = "renamed.mkv"
	q.ID = "movie/22"
	if _, ok := s.reservePiece(t.Context(), "pair", "new", q, extended); ok {
		t.Fatal("budget reset on restart, rename or policy edit")
	}
	ticket, ok = s.reservePiece(t.Context(), "other", "rev", q, extended)
	if !ok {
		t.Fatal("independent grant blocked")
	}
	if _, err := s.db.Exec("UPDATE verification_usage SET expires=0"); err != nil {
		t.Fatal(err)
	}
	q.Ticket = ticket
	q.Offset = 1 << 30
	if _, ok := s.reservePiece(t.Context(), "other", "rev", q, extended); ok {
		t.Fatal("expired ticket")
	}
}

func TestCD2BoundedSourceRead(t *testing.T) {
	for _, mode := range []string{"ok", "200", "redirect", "wrong-range", "short", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.Handle(service+"GetDownloadUrlPath", connect.NewUnaryHandler(service+"GetDownloadUrlPath", func(_ context.Context, r *connect.Request[pb.DownloadRequest]) (*connect.Response[pb.DownloadPath], error) {
				if r.Header().Get("Authorization") != "Bearer api-token" || !r.Msg.Lazy || r.Msg.Path != "/dir/test.mp4" {
					t.Error("bad signing request")
				}
				link := "/static/{SCHEME}/{HOST}/{PREVIEW}/dir/test.mp4?sign=secret"
				if mode == "foreign" {
					link = "https://other.invalid/static/file"
				}
				return connect.NewResponse(&pb.DownloadPath{Path: link}), nil
			}))
			mux.HandleFunc("/static/", func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" || r.Header.Get("Range") != "bytes=400000-400099" || r.URL.Query().Get("sign") != "secret" {
					t.Error("unsafe range request")
				}
				if mode == "200" {
					w.WriteHeader(200)
					return
				}
				if mode == "redirect" {
					http.Redirect(w, r, "/forbidden", 302)
					return
				}
				w.Header().Set("Content-Range", "bytes 400000-400099/4194304")
				if mode == "wrong-range" {
					w.Header().Set("Content-Range", "bytes 0-99/4194304")
				}
				w.WriteHeader(206)
				if mode != "short" {
					w.Write(make([]byte, 100))
				}
			})
			mux.HandleFunc("/forbidden", func(http.ResponseWriter, *http.Request) { t.Error("followed a redirect") })
			srv := httptest.NewServer(mux)
			defer srv.Close()
			c := cd{Endpoint: Endpoint{srv.URL, "api-token"}}
			data, err := c.readPiece(t.Context(), "/dir/test.mp4", verifyRequest{File: Video{"test.mp4", 4 << 20, file.SHA1}, Ticket: key(), Offset: 400000, Length: 100})
			if mode == "ok" {
				if err != nil || len(data) != 100 {
					t.Fatal("valid response rejected", err)
				}
			} else if err == nil || data != nil || strings.Contains(err.Error(), "secret") {
				t.Fatal("unsafe response")
			}
		})
	}
}

func TestCD2VerificationSequence(t *testing.T) {
	for _, mode := range []string{"ok", "nonlazy", "transfer", "unapproved", "bad-ack", "oversize", "third", "missing-stage"} {
		t.Run(mode, func(t *testing.T) {
			f := Video{"sample.mkv", 3 << 30, file.SHA1}
			mux := http.NewServeMux()
			var count, cancel atomic.Int32
			mux.Handle(service+"StartRemoteUpload", connect.NewUnaryHandler(service+"StartRemoteUpload", func(_ context.Context, r *connect.Request[pb.Start]) (*connect.Response[pb.ID], error) {
				return connect.NewResponse(&pb.ID{Id: "task"}), nil
			}))
			mux.Handle(service+"RemoteUploadControl", connect.NewUnaryHandler(service+"RemoteUploadControl", func(_ context.Context, r *connect.Request[pb.Cancel]) (*connect.Response[pb.Empty], error) {
				if r.Msg.Id == "task" && r.Msg.Cancel != nil {
					cancel.Add(1)
				}
				return connect.NewResponse(&pb.Empty{}), nil
			}))
			mux.Handle(service+"RemoteUploadChannel", connect.NewServerStreamHandler(service+"RemoteUploadChannel", func(_ context.Context, _ *connect.Request[pb.ID], stream *connect.ServerStream[pb.Event]) error {
				status := func(code int32) {
					stream.Send(&pb.Event{Id: "task", Event: &pb.Event_Status{Status: &pb.Status{State: code}}})
				}
				read := func(offset, length uint64) {
					stream.Send(&pb.Event{Id: "task", Event: &pb.Event_Read{Read: &pb.Read{Offset: offset, Length: length, Lazy: !(mode == "nonlazy" && length == verifyPiece)}}})
				}
				read(0, verifyPrefix)
				if mode == "transfer" {
					status(3)
				}
				if mode != "missing-stage" {
					status(1)
				}
				if mode == "oversize" {
					read(400000, verifyPiece+1)
				}
				if mode == "nonlazy" {
					read(0, verifyPiece)
				} else {
					read(96<<20, 192<<10)
				}
				if mode == "third" {
					read((96<<20)+(192<<10), 1024)
				}
				status(5)
				return nil
			}))
			mux.Handle(service+"RemoteReadData", connect.NewUnaryHandler(service+"RemoteReadData", func(_ context.Context, r *connect.Request[pb.ReadData]) (*connect.Response[pb.ReadAck], error) {
				index := count.Add(1)
				m := r.Msg
				if m.Id != "task" || !m.Last || m.Lazy != !(mode == "nonlazy" && index == 2) || len(m.Data) != int(m.Length) || m.Data[0] != 42 || index == 1 && (m.Offset != 0 || m.Length != verifyPrefix) || index == 2 && (mode == "nonlazy" && (m.Offset != 0 || m.Length != verifyPiece) || mode != "nonlazy" && (m.Offset != 96<<20 || m.Length != 192<<10)) {
					t.Error("wrong piece")
				}
				ack := &pb.ReadAck{Success: true, Received: m.Length, Last: true}
				if mode == "bad-ack" {
					ack.Received--
				}
				return connect.NewResponse(ack), nil
			}))
			srv := httptest.NewServer(mux)
			defer srv.Close()
			c := cd{Endpoint{srv.URL, "write"}, "probe"}
			ticket := key()
			calls := 0
			err := c.One(t.Context(), "/receive/sample.mkv", f, func(_ context.Context, q verifyRequest) ([]byte, string, error) {
				calls++
				if mode == "unapproved" {
					return nil, "", invalid
				}
				if q.File != f || !q.allowed() || calls == 2 && q.Ticket != ticket {
					t.Error("invalid request")
				}
				next := ""
				if calls == 1 || mode == "third" {
					next = ticket
				}
				return bytes.Repeat([]byte{42}, int(q.Length)), next, nil
			})
			want := map[string]int32{"ok": 2, "nonlazy": 2, "third": 2, "oversize": 1, "missing-stage": 1, "transfer": 1, "bad-ack": 1}[mode]
			reason := map[string]string{
				"oversize":      "单段超过 1 MiB",
				"third":         "检测到连续顺序读取",
				"missing-stage": "尚未收到预处理状态",
			}[mode]
			if reason != "" {
				if err == nil || !strings.Contains(err.Error(), reason) || strings.Contains(err.Error(), ticket) {
					t.Fatalf("unexpected diagnostic: %v", err)
				}
				if mode == "oversize" && !strings.Contains(err.Error(), "第 2 次读取，偏移 400000 字节，长度 1048577 字节") {
					t.Fatalf("missing range: %v", err)
				}
			}
			wantCalls, wantCancels := int(want), int32(1)
			if mode == "unapproved" {
				wantCalls = 1
			}
			if mode == "ok" || mode == "nonlazy" {
				wantCancels = 0
			}
			if count.Load() != want || calls != wantCalls || (err == nil) != (mode == "ok" || mode == "nonlazy") || cancel.Load() != wantCancels {
				t.Fatalf("fetch=%d sent=%d cancel=%d err=%v", calls, count.Load(), cancel.Load(), err)
			}
		})
	}
}

func TestVerificationPeerTransport(t *testing.T) {
	a, _, d := sharingApp(t)
	n := a.n
	f := Video{"sample.mkv", 4 << 30, file.SHA1}
	d.tree["/share"] = []*pb.Entry{fixtureEntry(f)}
	n.source = &verifyingDrive{fixtureDrive: d}
	if err := n.cfg.setPolicy("bob", Policy{ExtendedVerification: true, Shares: map[string]Share{"movie/11": {Dirs: []string{"/share"}, Digest: fingerprint([]Video{f})}}}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.URL.RawQuery != "" || r.URL.Path != meshPath+"/v1/verify" || r.Method != "POST" || r.Header.Get("X-NovaMesh-Token") != n.cfg.Peers["bob"].grant {
			t.Error("unexpected peer request")
		}
		var body bytes.Buffer
		body.ReadFrom(r.Body)
		if bytes.Contains(body.Bytes(), []byte("/share")) {
			t.Error("directory sent to peer")
		}
		out := a.serve(nil, &sdk.Request{Context: r.Context(), Method: r.Method, Path: r.URL.Path, Header: r.Header, Body: body.Bytes()})
		for k, v := range out.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(out.Status)
		w.Write(out.Body)
	}))
	defer srv.Close()
	old := client
	client = srv.Client()
	client.CheckRedirect = old.CheckRedirect
	defer func() { client = old }()
	b := meshTest(t).n
	p := &Peer{Endpoint: Endpoint{URL: srv.URL + meshPath, token: n.cfg.Peers["bob"].grant}}
	b.cfg.Peers["alice"] = p
	fetch := b.fetchVerification(Preview{ID: "movie/11", Peer: "alice", source: p})
	req := verifyRequest{File: f, Length: verifyPrefix}
	data, ticket, err := fetch(t.Context(), req)
	if err != nil || len(data) != verifyPrefix || !validKey(ticket) {
		t.Fatal("prefix", err)
	}
	req.Offset, req.Length, req.Ticket = 12000000, verifyPiece, ticket
	data, next, err := fetch(t.Context(), req)
	if err != nil || len(data) != int(req.Length) || !validKey(next) {
		t.Fatal("verification", err)
	}
	if _, _, err := fetch(t.Context(), req); err == nil {
		t.Fatal("ticket replayed")
	}
	req.Offset, req.Length, req.Ticket = 0, verifyPiece, next
	if data, next, err = fetch(t.Context(), req); err != nil || len(data) != verifyPiece || !validKey(next) {
		t.Fatal("third segment", err)
	}
	delete(b.cfg.Peers, "alice")
	if _, _, err := fetch(t.Context(), verifyRequest{File: f, Length: verifyPrefix}); err == nil {
		t.Fatal("unpaired")
	}
}

func TestVerificationNetworkError(t *testing.T) {
	for err, want := range map[error]string{
		context.Canceled: "请求已取消", context.DeadlineExceeded: "请求超时",
		&net.DNSError{Name: "hidden"}: "域名解析失败", syscall.ECONNREFUSED: "连接被拒绝",
		io.ErrUnexpectedEOF: "连接中断", syscall.EHOSTUNREACH: "网络不可达",
	} {
		wrapped := &url.Error{Op: "Post", URL: "https://hidden", Err: err}
		got := verificationNetworkError(verifyRequest{Ticket: "hidden"}, "请求", wrapped)
		if got.Error() != "请求好友校验片段失败 · 第 2 段 · "+want {
			t.Error(got)
		}
	}
}
