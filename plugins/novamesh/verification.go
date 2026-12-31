package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"

	pb "github.com/faroxdev/novaemby-plugins/plugins/novamesh/internal/wire"
)

const (
	verifyPrefix = 128 << 10
	verifyLimit  = 1 << 20
	verifyHeader = "NovaMesh-Verify"
)

// The peer cannot specify a path, URL or CD2 upload ID. The sharing node
// resolves this exact video against the current authorized manifest each time.
type verifyRequest struct {
	ID             string
	File           Video
	Ticket         string
	Offset, Length uint64
}

// Only the two bounded lazy reads observed during 115 preprocessing. Never
// allow an entire file, a third read, or a general-purpose Range proxy.
func (q verifyRequest) allowed() bool { return q.rangeProblem() == "" }

func (q verifyRequest) rangeProblem() string {
	switch {
	case q.File.Size <= verifyLimit:
		return "文件不大于 1 MiB"
	case q.Length == 0:
		return "读取长度为零"
	case q.Length > verifyLimit-verifyPrefix:
		return "单段超过 896 KiB"
	case q.Offset > uint64(q.File.Size)-q.Length:
		return "读取范围超出文件末尾"
	case q.Ticket == "":
		if q.Offset != 0 || q.Length != verifyPrefix {
			return "首段必须从文件开头读取 128 KiB"
		}
	case !validKey(q.Ticket):
		return "第二段校验凭据无效"
	case q.Offset == 0:
		return "第二段偏移量不能为零"
	}
	return ""
}

func (q verifyRequest) readProblem(reads int, lazy, preprocessing bool) string {
	switch {
	case !lazy:
		return "请求不是延迟读取"
	case reads >= 2:
		return "每次秒传最多读取两段"
	case reads == 1 && !preprocessing:
		return "请求第二段时尚未收到预处理状态"
	default:
		return q.rangeProblem()
	}
}

type pieceFetcher func(context.Context, verifyRequest) ([]byte, string, error)

// Transport errors may contain peer URLs and addresses. Only expose a fixed category.
func verificationNetworkError(q verifyRequest, stage string, err error) error {
	var dns *net.DNSError
	var cert *tls.CertificateVerificationError
	var netErr net.Error
	reason := "网络或协议错误"
	switch {
	case errors.Is(err, context.Canceled):
		reason = "请求已取消"
	case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout():
		reason = "请求超时"
	case errors.As(err, &dns):
		reason = "域名解析失败"
	case errors.As(err, &cert):
		reason = "TLS 证书校验失败"
	case errors.Is(err, syscall.ECONNREFUSED):
		reason = "连接被拒绝"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		reason = "连接中断"
	case errors.Is(err, syscall.ENETUNREACH), errors.Is(err, syscall.EHOSTUNREACH):
		reason = "网络不可达"
	}
	part := 1
	if q.Ticket != "" {
		part = 2
	}
	log.Printf("好友校验片段 stage=%s reason=%s read=%d offset=%d length=%d", stage, reason, part, q.Offset, q.Length)
	return fmt.Errorf("%s好友校验片段失败 · 第 %d 段 · %s", stage, part, reason)
}

func (n *node) fetchVerification(v Preview) pieceFetcher {
	return func(ctx context.Context, q verifyRequest) ([]byte, string, error) {
		n.mu.RLock()
		active := v.source != nil && n.cfg.Peers[v.Peer] == v.source
		n.mu.RUnlock()
		if !active || !q.allowed() {
			return nil, "", errors.New("好友或校验请求已变化，请重新核对")
		}
		q.ID = v.ID
		body, err := json.Marshal(q)
		if err != nil {
			return nil, "", invalid
		}
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, v.source.URL+"/v1/verify", bytes.NewReader(body))
		if err != nil {
			return nil, "", invalid
		}
		setPeerToken(r, v.source.token)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept-Encoding", "identity")
		res, err := client.Do(r)
		if err != nil {
			return nil, "", verificationNetworkError(q, "请求", err)
		}
		defer res.Body.Close()
		switch res.StatusCode {
		case http.StatusOK:
		case http.StatusTooManyRequests:
			return nil, "", errors.New("好友端校验额度不足或校验已失效，已停止")
		case http.StatusServiceUnavailable:
			return nil, "", errors.New("好友端忙或文件清单已变化，请稍后重新核对")
		case http.StatusBadGateway:
			return nil, "", errors.New("好友端 CD2 无法读取校验片段，请检查只读密钥的文件读取权限和分段读取支持")
		default:
			return nil, "", errors.New("好友端未提供校验片段，请确认双方已升级至 0.4.0 或以上并核对文件授权")
		}
		ticket := res.Header.Get(verifyHeader)
		if res.Header.Get("Content-Type") != "application/octet-stream" || res.Header.Get("Content-Encoding") != "" ||
			q.Ticket == "" && !validKey(ticket) || q.Ticket != "" && ticket != "" {
			return nil, "", errors.New("好友校验响应无效")
		}
		data, err := io.ReadAll(io.LimitReader(res.Body, int64(q.Length)+1))
		if err != nil {
			return nil, "", verificationNetworkError(q, "读取", err)
		}
		if uint64(len(data)) != q.Length {
			return nil, "", errors.New("好友校验片段长度不符")
		}
		return data, ticket, nil
	}
}

// Charge before reading. The durable counter is shared across attempts,
// aliases, library rescans and permission edits for this pairing and content.
// Only a returned prefix issues a short-lived ticket for one further range.
func (s *taskStore) reservePiece(ctx context.Context, pairing, revision string, q verifyRequest) (string, bool) {
	if s.db == nil || !q.allowed() {
		return "", false
	}
	file := fingerprint([]string{pairing, q.File.SHA1})
	bind := func(ticket string) string { return fingerprint([]any{revision, q.ID, q.File, ticket}) }
	now := time.Now().Unix()
	if q.Ticket == "" {
		ticket := key()
		r, err := s.db.ExecContext(ctx, `
			INSERT INTO verification_usage(file,used,ticket,expires) VALUES(?,?,?,?)
			ON CONFLICT(file) DO UPDATE SET used=used+excluded.used,ticket=excluded.ticket,expires=excluded.expires
			WHERE used+excluded.used<=?`, file, q.Length, bind(ticket), now+90, verifyLimit)
		if err != nil {
			return "", false
		}
		rows, err := r.RowsAffected()
		return ticket, err == nil && rows == 1
	}
	r, err := s.db.ExecContext(ctx, `
		UPDATE verification_usage SET used=used+?,ticket='',expires=0
		WHERE file=? AND ticket=? AND expires>? AND used+?<=?`, q.Length, file, bind(q.Ticket), now, q.Length, verifyLimit)
	if err != nil {
		return "", false
	}
	rows, err := r.RowsAffected()
	return "", err == nil && rows == 1
}

type pieceReader interface {
	readPiece(context.Context, string, verifyRequest) ([]byte, error)
}

var verificationSlots = make(chan struct{}, 2)

// Only CD2's local signed path is used. Do not follow redirects, forward the
// API key, consume a full-body fallback, or propagate signed URLs in errors.
func (d cd) readPiece(ctx context.Context, file string, q verifyRequest) ([]byte, error) {
	if !q.allowed() {
		return nil, invalid
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	link, err := unary[pb.DownloadRequest, pb.DownloadPath](ctx, d, "GetDownloadUrlPath", &pb.DownloadRequest{Path: file, Lazy: true})
	if err != nil {
		return nil, invalid
	}
	base, err := url.Parse(d.URL)
	if err != nil || !strings.HasPrefix(link.Path, "/static/") {
		return nil, invalid
	}
	signed := strings.NewReplacer("{SCHEME}", base.Scheme, "{HOST}", base.Host, "{PREVIEW}", "false").Replace(link.Path)
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, d.URL+signed, nil)
	if err != nil || r.URL.Host != base.Host || r.URL.Scheme != base.Scheme || r.URL.Fragment != "" {
		return nil, invalid
	}
	interval := fmt.Sprintf("%d-%d", q.Offset, q.Offset+q.Length-1)
	r.Header.Set("Range", "bytes="+interval)
	r.Header.Set("Accept-Encoding", "identity")
	res, err := cdHTTP.Do(r)
	if err != nil {
		return nil, invalid
	}
	defer res.Body.Close()
	encoding := res.Header.Get("Content-Encoding")
	if res.StatusCode != http.StatusPartialContent || res.Header.Get("Content-Range") != fmt.Sprintf("bytes %s/%d", interval, q.File.Size) ||
		res.ContentLength >= 0 && res.ContentLength != int64(q.Length) || encoding != "" && encoding != "identity" {
		return nil, invalid
	}
	data := make([]byte, q.Length)
	if _, err := io.ReadFull(res.Body, data); err != nil {
		return nil, invalid
	}
	return data, nil
}
