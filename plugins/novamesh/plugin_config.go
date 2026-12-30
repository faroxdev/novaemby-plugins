package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

// NovaEmby holds the secrets. Only an explicit save contacts CD2. A restart
// must still restore the last saved configuration when the drive is offline.
func (a *meshApp) configure(h *sdk.Host, cfg sdk.Config) error {
	if err := a.applyDriveConfig(cfg, true); err != nil {
		return err
	}
	if h != nil {
		a.reportSetup(h)
		read := strings.TrimSpace(cfg.String("cd2ReadKey")) != ""
		write := strings.TrimSpace(cfg.String("cd2WriteKey")) != ""
		if read || write {
			h.Info("CD2 根目录读取验证通过", "share", read, "receive", write)
		}
	}
	return nil
}

func (a *meshApp) applyDriveConfig(cfg sdk.Config, verify bool) error {
	n := a.n
	if !n.copying.TryLock() {
		return errors.New("正在接收文件或验证连接，请稍后再保存")
	}
	defer n.copying.Unlock()
	n.mu.RLock()
	read, write, err := n.cfg.driveEndpoints(cfg)
	n.mu.RUnlock()
	if err != nil {
		return err
	}
	if verify {
		if err := validateDrives(read, write); err != nil {
			return err
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if read != n.cfg.CD2Read || write != n.cfg.CD2Write {
		n.cfg.CD2Read, n.cfg.CD2Write = read, write
		n.setDrives()
	}
	return nil
}

func (c *Config) driveEndpoints(cfg sdk.Config) (Endpoint, Endpoint, error) {
	addr := strings.TrimRight(strings.TrimSpace(cfg.String("cd2URL")), "/")
	read := strings.TrimSpace(cfg.String("cd2ReadKey"))
	write := strings.TrimSpace(cfg.String("cd2WriteKey"))
	if read == "" && write == "" && addr != "" {
		return Endpoint{}, Endpoint{}, errors.New("请至少填写一把 CD2 密钥，或清空地址以停用 CD2")
	}
	if read != "" && read == write {
		return Endpoint{}, Endpoint{}, errors.New("CD2 只读和读写密钥必须不同")
	}
	parse := func(token string, old Endpoint) (Endpoint, error) {
		if token == "" {
			return Endpoint{}, nil
		}
		if token == old.token && addr != old.URL {
			return Endpoint{}, errors.New("更换 CD2 地址时请更换对应密钥")
		}
		if token != old.token && c.usedKey(token) {
			return Endpoint{}, errors.New("请勿复用其他连接的密钥")
		}
		if len(token) < 16 || len(token) > 16384 || strings.ContainsAny(token, " \t\r\n\x00") {
			return Endpoint{}, errors.New("请填写至少 16 位的原始 API Key，不加 Bearer 前缀")
		}
		ep := Endpoint{URL: addr, token: token}
		if err := ep.validateURL(); err != nil {
			return Endpoint{}, errors.New("请使用 HTTPS 或本机、私网 IP 的 HTTP 地址，不含账号、查询参数或片段")
		}
		return ep, nil
	}
	r, err := parse(read, c.CD2Read)
	if err != nil {
		return Endpoint{}, Endpoint{}, fmt.Errorf("分享密钥验证失败，%w", err)
	}
	w, err := parse(write, c.CD2Write)
	if err != nil {
		return Endpoint{}, Endpoint{}, fmt.Errorf("接收密钥验证失败，%w", err)
	}
	return r, w, nil
}

// OnConfigure has no request context. Share a short deadline across both
// read-only checks, keeping the previous endpoints available until both pass.
func validateDrives(read, write Endpoint) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var failures [2]error
	for i, ep := range []Endpoint{read, write} {
		if ep.URL == "" {
			continue
		}
		wg.Go(func() {
			_, failures[i] = (cd{Endpoint: ep}).List(ctx, "/")
		})
	}
	wg.Wait()
	if failures[0] != nil && failures[1] != nil {
		if failures[0].Error() == failures[1].Error() {
			return fmt.Errorf("分享和接收密钥验证失败，%w", failures[0])
		}
		return fmt.Errorf("分享密钥验证失败，%w。接收密钥验证失败，%w", failures[0], failures[1])
	}
	if failures[0] != nil {
		return fmt.Errorf("分享密钥验证失败，%w", failures[0])
	}
	if failures[1] != nil {
		return fmt.Errorf("接收密钥验证失败，%w", failures[1])
	}
	return nil
}
