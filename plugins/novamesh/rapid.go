package main

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"log"
	"net/http"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode"

	"connectrpc.com/connect"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

type Video struct {
	Name string
	Size int64
	SHA1 string
}

var videoExt = regexp.MustCompile(`(?i)\.(mkv|mp4|ts|m4v|avi|mov|m2ts|tp|webm)$`)
var hashRE = regexp.MustCompile(`^[A-F0-9]{40}$`)

// Use a stable key for strings.EqualFold, including non-ASCII filenames.
func foldedName(name string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' {
			return r - 'a' + 'A'
		}
		if r < 128 {
			return r
		}
		best := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			best = min(best, next)
		}
		return best
	}, name)
}

func validate(files []Video) error { return validateFormats(files, defaultVideoFormats) }
func validateFormats(files []Video, formats string) error {
	if len(files) == 0 || len(files) > 500 {
		return errors.New("每批需有 1–500 个视频")
	}
	seen := map[string]bool{}
	for _, f := range files {
		lower := foldedName(f.Name)
		if !validMediaName(f.Name) || !allows(formats, f.Name) || !hashRE.MatchString(f.SHA1) || f.Size <= 0 || f.Size > 1<<48 || seen[lower] {
			return errors.New("文件名重复、文件信息不完整或缺少 SHA1")
		}
		seen[lower] = true
	}
	return nil
}

type DirectoryReader interface {
	List(context.Context, string) ([]*pb.Entry, error)
}
type Drive interface {
	DirectoryReader
	One(context.Context, string, Video, pieceFetcher) error
}
type cd struct {
	Endpoint
	device string
}

const service = "/clouddrive.CloudDriveFileSrv/"

var cdHTTP = &http.Client{CheckRedirect: client.CheckRedirect}

func rpc[A, B any](d cd, method string, msg *A) (*connect.Client[A, B], *connect.Request[A]) {
	c := connect.NewClient[A, B](cdHTTP, d.URL+service+method, connect.WithGRPCWeb())
	r := connect.NewRequest(msg)
	r.Header().Set("Authorization", "Bearer "+d.token)
	return c, r
}
func unary[A, B any](ctx context.Context, d cd, method string, msg *A) (*B, error) {
	c, r := rpc[A, B](d, method, msg)
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	resp, e := c.CallUnary(ctx, r)
	if e != nil {
		return nil, fmt.Errorf("CD2 %s 未确认", method)
	}
	return resp.Msg, nil
}
func listError(err error) error {
	// Upstream errors can contain account identifiers and private directory paths.
	switch connect.CodeOf(err) {
	case connect.CodeUnauthenticated:
		return errors.New("CD2 凭据无效或已过期，请核对 Key")
	case connect.CodePermissionDenied:
		return errors.New("CD2 拒绝列出此目录，请核对 Key 的可见范围")
	case connect.CodeNotFound:
		return errors.New("CD2 找不到目录，请核对挂载名和路径")
	case connect.CodeDeadlineExceeded:
		return errors.New("CD2 读取目录超时")
	case connect.CodeUnimplemented:
		return errors.New("CD2 接口不可用，请核对服务根地址与 gRPC-Web 代理")
	default:
		return errors.New("CD2 无法完整读取目录，请检查服务地址、网络和访问权限")
	}
}
func (d cd) List(ctx context.Context, dir string) ([]*pb.Entry, error) {
	var all []*pb.Entry
	err := d.walk(ctx, dir, func(x *pb.Entry) bool { all = append(all, x); return false })
	if err != nil {
		return nil, err
	}
	return all, nil
}
func (d cd) walk(ctx context.Context, dir string, visit func(*pb.Entry) bool) error {
	if !browseDir(dir) {
		return errors.New("目录不合法")
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	c, r := rpc[pb.ListDir, pb.Items](d, "GetSubFiles", &pb.ListDir{Path: dir, Refresh: true})
	s, e := c.CallServerStream(ctx, r)
	if e != nil {
		return listError(e)
	}
	defer s.Close()
	count := 0
	for s.Receive() {
		for _, entry := range s.Msg().Entries {
			count++
			if count > 50000 {
				return errors.New("目录过大")
			}
			if entry != nil && visit(entry) {
				return nil
			}
		}
	}
	if s.Err() != nil {
		return listError(s.Err())
	}
	return nil
}

// The read-back must be fresh. Stop streaming once the exact target is
// verified rather than retaining and decoding every later page.
func checkTarget(ctx context.Context, d Drive, dir, target string, f Video) error {
	found := false
	match := func(x *pb.Entry) bool {
		found = x != nil && !x.Directory && !x.Forbidden && x.Name == target && (x.Full == "" || x.Full == path.Join(dir, target)) && x.Size == f.Size && strings.EqualFold(x.Hashes[2], f.SHA1)
		return found
	}
	if stream, ok := d.(cd); ok {
		if err := stream.walk(ctx, dir, match); err != nil {
			return err
		}
	} else {
		after, err := d.List(ctx, dir)
		if err != nil {
			return err
		}
		for _, x := range after {
			if match(x) {
				break
			}
		}
	}
	if !found {
		return errors.New("目标文件大小或 SHA1 未核实，请核对这部作品")
	}
	return nil
}
func manifest(ctx context.Context, d DirectoryReader, dirs []string) ([]Video, error) {
	return locateVideos(ctx, d, dirs, nil)
}
func locateVideos(ctx context.Context, d DirectoryReader, dirs []string, locations map[Video]string) ([]Video, error) {
	var files []Video
	for _, dir := range dirs {
		entries, e := d.List(ctx, dir)
		if e != nil {
			return nil, e
		}
		part, e := videosInDirFormats(dir, entries, formatsFrom(ctx))
		if e != nil {
			return nil, e
		}
		files = append(files, part...)
		if locations != nil {
			for _, v := range part {
				locations[v] = path.Join(dir, v.Name)
			}
		}
	}
	return files, validateFormats(files, formatsFrom(ctx))
}
func videosInDir(dir string, entries []*pb.Entry) ([]Video, error) {
	return videosInDirFormats(dir, entries, defaultVideoFormats)
}
func videosInDirFormats(dir string, entries []*pb.Entry, formats string) ([]Video, error) {
	var files []Video
	for _, x := range entries {
		if x == nil || x.Directory || !allows(formats, x.Name) {
			continue
		}
		if x.Forbidden || x.FileType != 1 || x.Full != "" && x.Full != path.Join(dir, x.Name) {
			return nil, errors.New("文件不可访问")
		}
		files = append(files, Video{x.Name, x.Size, strings.ToUpper(x.Hashes[2])})
	}
	if len(files) == 0 {
		return nil, errors.New("请授权具体电影或季目录")
	}
	return files, validateFormats(files, formats)
}

func (d cd) One(ctx context.Context, dest string, f Video, fetch pieceFetcher) (err error) {
	return d.upload(ctx, dest, f, fetch, nil)
}
func (d cd) upload(ctx context.Context, dest string, f Video, fetch pieceFetcher, subtitle []byte) (err error) {
	if subtitle != nil && (fetch != nil || len(subtitle) == 0 || len(subtitle) > maxSubtitle || int64(len(subtitle)) != f.Size || fmt.Sprintf("%X", sha1.Sum(subtitle)) != f.SHA1) {
		return errors.New("字幕内容未通过校验")
	}
	var sent uint64
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	start, e := unary[pb.Start, pb.ID](ctx, d, "StartRemoteUpload", &pb.Start{Path: dest, Size: uint64(f.Size), Hashes: map[uint32]string{2: f.SHA1}})
	if e != nil || start.Id == "" {
		return fmt.Errorf("未确认 CD2 任务，停止并检查任务列表 · %w", errCancelUnknown)
	}
	id := start.Id
	defer func() {
		if err != nil {
			_, e := unary[pb.Cancel, pb.Empty](context.Background(), d, "RemoteUploadControl", &pb.Cancel{Id: id, Cancel: &pb.Empty{}})
			if e != nil {
				err = fmt.Errorf("%w；%w", err, errCancelUnknown)
			}
		}
	}()
	c, r := rpc[pb.ID, pb.Event](d, "RemoteUploadChannel", &pb.ID{Id: d.device})
	s, e := c.CallServerStream(ctx, r)
	if e != nil {
		return errors.New("CD2 通道未建立")
	}
	defer s.Close()
	var ticket string
	var chain verifyChain
	var preprocessing bool
	for s.Receive() {
		x := s.Msg()
		if x.Id != id {
			continue
		}
		switch v := x.Event.(type) {
		case *pb.Event_Read:
			read := v.Read
			if subtitle != nil {
				size := uint64(len(subtitle))
				if read.Length == 0 || read.Length > size || read.Offset > size-read.Length || sent+read.Length > size*3 {
					return errors.New("字幕读取超出文件范围")
				}
				sent += read.Length
				ack, e := unary[pb.ReadData, pb.ReadAck](ctx, d, "RemoteReadData", &pb.ReadData{Id: id, Offset: read.Offset, Length: read.Length, Lazy: read.Lazy, Data: subtitle[read.Offset : read.Offset+read.Length], Last: true})
				if e != nil || !ack.Success || ack.Received != read.Length || !ack.Last {
					return errors.New("CD2 未确认字幕写入")
				}
				continue
			}
			reads := len(chain.Reads)
			req := verifyRequest{File: f, Ticket: ticket, Offset: read.Offset, Length: read.Length, part: reads + 1}
			reason := ""
			if reads > 0 && !preprocessing {
				reason = "后续读取时尚未收到预处理状态"
			} else {
				reason = chain.accept(req)
			}
			if reason != "" {
				// Log only protocol metadata. Never serialize the request or the ticket.
				log.Printf("CD2 拒绝校验读取 reason=%s read=%d offset=%d length=%d size=%d lazy=%t preprocessing=%t",
					reason, reads+1, req.Offset, req.Length, f.Size, read.Lazy, preprocessing)
				return fmt.Errorf("CD2 秒传校验已停止 · %s（第 %d 次读取，偏移 %d 字节，长度 %d 字节）", reason, reads+1, req.Offset, req.Length)
			}
			if fetch == nil {
				return errors.New("未配置秒传校验来源")
			}
			data, next, err := fetch(ctx, req)
			if err != nil {
				return err
			}
			if uint64(len(data)) != read.Length || reads == 0 && !validKey(next) {
				return errors.New("好友返回的校验片段不完整")
			}
			ack, err := unary[pb.ReadData, pb.ReadAck](ctx, d, "RemoteReadData", &pb.ReadData{
				Id: id, Offset: read.Offset, Length: read.Length, Lazy: read.Lazy, Data: data, Last: true,
			})
			if err != nil || !ack.Success || ack.Received != read.Length || !ack.Last {
				return errors.New("CD2 未完整确认校验片段")
			}
			ticket = next
		case *pb.Event_Hash:
			if v.Hash.Kind != 2 || v.Hash.Block != nil {
				return errors.New("CD2 要求额外的文件摘要，已停止")
			}
			_, e = unary[pb.Hash, pb.Empty](ctx, d, "RemoteHashProgress", &pb.Hash{Id: id, Hashed: uint64(f.Size), Size: uint64(f.Size), Kind: 2, Value: &f.SHA1})
			if e != nil {
				return e
			}
		case *pb.Event_Status:
			switch v.Status.State {
			case 5:
				return nil
			case 1:
				preprocessing = true
			case 0, 7:
				preprocessing = false
				continue
			case 3:
				if subtitle != nil {
					continue
				}
				return errors.New("CD2 转入普通上传，已取消")
			default:
				return fmt.Errorf("CD2 未秒传，状态 %d", v.Status.State)
			}
		default:
			return errors.New("未识别的事件")
		}
	}
	return errors.New("未收到完成确认")
}

func receive(ctx context.Context, d Drive, dest string, files []Video) (int, error) {
	return receiveChecked(ctx, d, dest, "", files, nil, func(int, string) error { return nil })
}

var errCancelUnknown = errors.New("取消未确认，请检查 CD2")

// Distinguish a file failure from a failed queue checkpoint or cancellation.
type fileFailure struct{ error }

func (e fileFailure) Unwrap() error { return e.error }

var errTargetExists = errors.New("目标有同名文件，这部作品未提交")

func receiveChecked(ctx context.Context, d Drive, dest, id string, files []Video, fetch pieceFetcher, progress func(int, string) error) (int, error) {
	if !browseDir(dest) {
		return 0, errors.New("目录未配置")
	}
	if e := validateFormats(files, formatsFrom(ctx)); e != nil {
		return 0, e
	}
	a, e := d.List(ctx, dest)
	if e != nil {
		return 0, e
	}
	targets, originals := map[string]bool{}, map[string]string{}
	for _, f := range files {
		name := foldedName(targetName(id, f.Name))
		if name == "" || targets[name] {
			return 0, errUncertain
		}
		targets[name] = true
		originals[foldedName(f.Name)] = f.SHA1
	}
	for _, x := range a {
		if x == nil {
			continue
		}
		name := foldedName(x.Name)
		hash, ok := originals[name]
		if targets[name] || ok && (x.Hashes[2] == "" || strings.EqualFold(x.Hashes[2], hash)) {
			return 0, errTargetExists
		}
	}
	for i, f := range files {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		if err := progress(i, "尝试秒传"); err != nil {
			return i, err
		}
		if err := d.One(ctx, path.Join(dest, targetName(id, f.Name)), f, fetch); err != nil {
			return i, fileFailure{err}
		}
		if err := progress(i, "核验中"); err != nil {
			return i, err
		}
		if err := checkTarget(ctx, d, dest, targetName(id, f.Name), f); err != nil {
			return i, err
		}
		if err := progress(i, "已核验"); err != nil {
			return i, err
		}
	}
	return len(files), nil
}
