package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Both manual checks and the background worker share one gate per peer.
// Do not hold the node lock during a wait, a host call or a network request.
type manifestGate struct {
	busy         chan struct{}
	next         time.Time
	failures     int
	blockedUntil time.Time
}
type manifestQueue struct {
	mu    sync.Mutex
	gates map[string]*manifestGate
}

func (q *manifestQueue) gate(name string) *manifestGate {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.gates == nil {
		q.gates = map[string]*manifestGate{}
	}
	if g := q.gates[name]; g != nil {
		return g
	}
	g := &manifestGate{busy: make(chan struct{}, 1)}
	q.gates[name] = g
	return g
}

type cooldownError struct {
	until     time.Time
	requested bool
}

func (e *cooldownError) Error() string {
	return "好友限流，请于 " + e.until.Local().Format("15:04:05") + " 后再核对"
}

type manifestError struct {
	code  int
	after time.Duration
}

func (e *manifestError) Error() string { return fmt.Sprintf("好友服务器返回 HTTP %d", e.code) }
func retryDelay(value string) time.Duration {
	if n, err := strconv.ParseUint(value, 10, 32); err == nil {
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(value); err == nil {
		return time.Until(t)
	}
	return 0
}

func (n *node) readManifest(ctx context.Context, name string, peer *Peer, id string) ([]Video, error) {
	g := n.manifests.gate(name)
	select {
	case g.busy <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-g.busy }()
	if time.Now().Before(g.blockedUntil) {
		return nil, &cooldownError{until: g.blockedUntil}
	}
	for attempt := 0; ; attempt++ {
		if delay := time.Until(g.next); delay > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n.mu.RLock()
		same := n.cfg.Peers[name] == peer && n.peers[name].Offers[id]
		formats := n.cfg.prefs.VideoFormats
		n.mu.RUnlock()
		if !same {
			return nil, errors.New("好友或授权已变更")
		}
		g.next = time.Now().Add(time.Second)
		var files []Video
		if ctx.Value(workerRequest{}) != nil {
			n.tasks.mu.Lock()
			paused := n.tasks.paused != nil
			n.tasks.mu.Unlock()
			if paused {
				return nil, errQueuePaused
			}
		}
		route := "/v1/manifest?id=" + id
		if formats != "" {
			route += "&strm=" + strings.ReplaceAll(formats, " ", ",")
		}
		err := remote(ctx, peer, route, &files)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var temporary *manifestError
		if !errors.As(err, &temporary) {
			g.failures = 0
			return files, err
		}
		wait := max(temporary.after, 2*time.Second<<attempt)
		// Never loop on a long upstream cooldown or block other peers behind it.
		g.next = time.Now().Add(wait)
		if attempt == 2 || wait > 10*time.Second {
			g.failures++
			if g.failures >= 3 || wait > 10*time.Second {
				g.blockedUntil = time.Now().Add(max(30*time.Second, wait))
				g.next = g.blockedUntil
				g.failures = 0
				return nil, &cooldownError{until: g.blockedUntil, requested: true}
			}
			return nil, fmt.Errorf("%w，请稍后核对该作品的文件和 SHA1", err)
		}
	}
}
