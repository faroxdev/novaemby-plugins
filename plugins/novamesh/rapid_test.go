package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

var file = Video{"test.mp4", 123, strings.Repeat("A", 40)}

func TestRapidOnly(t *testing.T) {
	for _, mode := range []string{"ok", "read", "transfer", "block", "duplicate", "mismatch", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			var starts, cancels, hashes atomic.Int32
			mux := http.NewServeMux()
			mux.Handle(service+"StartRemoteUpload", connect.NewUnaryHandler(service+"StartRemoteUpload", func(_ context.Context, r *connect.Request[pb.Start]) (*connect.Response[pb.ID], error) {
				starts.Add(1)
				if r.Msg.Path != "/disk/in/test.mp4" || r.Msg.Hashes[2] != file.SHA1 || r.Msg.CanHash {
					t.Error("unexpected upload request")
				}
				return connect.NewResponse(&pb.ID{Id: "task"}), nil
			}))
			mux.Handle(service+"GetSubFiles", connect.NewServerStreamHandler(service+"GetSubFiles", func(_ context.Context, _ *connect.Request[pb.ListDir], s *connect.ServerStream[pb.Items]) error {
				m := &pb.Items{}
				if starts.Load() > 0 || mode == "duplicate" {
					x := &pb.Entry{Name: file.Name, Size: file.Size, Hashes: map[uint32]string{2: file.SHA1}}
					if mode == "mismatch" {
						x.Size++
					}
					m.Entries = []*pb.Entry{x}
				}
				return s.Send(m)
			}))
			mux.Handle(service+"RemoteUploadControl", connect.NewUnaryHandler(service+"RemoteUploadControl", func(_ context.Context, r *connect.Request[pb.Cancel]) (*connect.Response[pb.Empty], error) {
				if r.Msg.Id != "task" || r.Msg.Cancel == nil {
					t.Error("wrong cancel")
				}
				cancels.Add(1)
				return connect.NewResponse(&pb.Empty{}), nil
			}))
			mux.Handle(service+"RemoteHashProgress", connect.NewUnaryHandler(service+"RemoteHashProgress", func(_ context.Context, r *connect.Request[pb.Hash]) (*connect.Response[pb.Empty], error) {
				if r.Msg.GetValue() != file.SHA1 {
					t.Error("wrong hash")
				}
				hashes.Add(1)
				return connect.NewResponse(&pb.Empty{}), nil
			}))
			mux.Handle(service+"RemoteUploadChannel", connect.NewServerStreamHandler(service+"RemoteUploadChannel", func(_ context.Context, _ *connect.Request[pb.ID], s *connect.ServerStream[pb.Event]) error {
				x := &pb.Event{Id: "task"}
				switch mode {
				case "read":
					x.Event = &pb.Event_Read{Read: &pb.Read{Length: 1}}
				case "transfer":
					x.Event = &pb.Event_Status{Status: &pb.Status{State: 3}}
				case "block":
					x.Event = &pb.Event_Hash{Hash: &pb.RequestHash{Kind: 2, Block: new(uint32)}}
				case "disconnect":
					return nil
				default:
					if err := s.Send(&pb.Event{Id: "task", Event: &pb.Event_Hash{Hash: &pb.RequestHash{Kind: 2}}}); err != nil {
						return err
					}
					x.Event = &pb.Event_Status{Status: &pb.Status{State: 5}}
				}
				return s.Send(x)
			}))
			srv := httptest.NewServer(mux)
			defer srv.Close()
			files := []Video{file}
			if mode != "ok" {
				files = append(files, Video{"next.mp4", 123, file.SHA1})
			}
			n, err := receive(t.Context(), cd{Endpoint{URL: srv.URL, token: "token"}, "device"}, "/disk/in", files)
			if mode == "ok" {
				if n != 1 || err != nil || hashes.Load() != 1 || cancels.Load() != 0 {
					t.Fatal(n, err)
				}
			} else if n != 0 || err == nil {
				t.Fatal("expected failure")
			}
			if mode == "duplicate" {
				if starts.Load() != 0 {
					t.Fatal("overwrite")
				}
			} else if starts.Load() != 1 {
				t.Fatal("unexpected start count", starts.Load(), err)
			}
			if mode != "duplicate" && mode != "mismatch" && mode != "ok" && (cancels.Load() != 1 || hashes.Load() != 0) {
				t.Fatal("missing abort", err)
			}
		})
	}
}
func TestRejectManifest(t *testing.T) {
	for _, f := range []Video{{"../a.mp4", 2, file.SHA1}, {"a.mp4", 2, ""}, {"a.txt", 2, file.SHA1}, {"TEST.MP4", 123, file.SHA1}} {
		if validate([]Video{file, f}) == nil {
			t.Fatal(f)
		}
	}
}
