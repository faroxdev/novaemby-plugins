package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"
)

type Preview struct {
	owners                                             map[Video]string
	senders                                            map[string]*Peer
	ID, Name, Peer, Digest, Default, Quality, Previous string
	Files, Held                                        []Video
	Total                                              int64
	Dirs                                               map[string]string
	Existing                                           map[string]bool
	FileIndex                                          []int
	binding, raw                                       string
	source                                             *Peer
}

func (n *node) plan(ctx context.Context, id, peer string) (Preview, error) {
	return n.transferPlan(ctx, id, peer, true)
}

func (n *node) transferPlan(ctx context.Context, id, peer string, resolve bool) (Preview, error) {
	return n.sourcePlan(ctx, id, peer, resolve, false)
}

func (n *node) sourcePlan(ctx context.Context, id, peer string, resolve, joint bool) (Preview, error) {
	n.mu.RLock()
	l, b, p := n.own, n.peers[peer], n.cfg.Peers[peer]
	t, ok := b.Titles[id]
	local, exists := l.Titles[id]
	extra, arrived := n.arrivals[id]
	have := mergeEpisodes(l.Episodes[id], extra)
	exists = exists || arrived
	blocked := n.cfg.prefs.Hidden[id] != "" || n.status[peer] != "" || n.receiver == nil || n.status[n.cfg.Name] != "" || stale(l) || stale(b) || len(l.Titles) == 0 || p == nil || p.URL == "" || !ok || !b.Offers[id] || !validID.MatchString(id) || conflict(local, t)
	var others []Library
	for _, other := range n.peers {
		others = append(others, other)
	}
	conflictYear := yearConflict(l, others, id)
	pref := n.cfg.policy(peer)
	label := cmp.Or(pref.Movie, n.cfg.prefs.Movie)
	if strings.HasPrefix(id, "tv/") {
		label = cmp.Or(pref.TV, n.cfg.prefs.TV)
	}
	v := Preview{ID: id, Name: t.Name, Peer: peer, Dirs: n.cfg.Destinations, Default: label, source: p}
	if v.Default == "" && len(v.Dirs) == 1 {
		for key := range v.Dirs {
			v.Default = key
		}
	}
	version := n.receiverVersion
	host, ids := n.hostCatalog, n.cfg.prefs.LibraryIDs
	formats := n.cfg.prefs.Videos()
	scope := n.binding(localSource)
	n.mu.RUnlock()
	if !joint && arrived && len(diffEpisodes(have, b.Episodes[id])) == 0 {
		return v, errors.New("作品已入库或已无缺集，请刷新差异")
	}
	if conflictYear {
		return v, errors.New("好友片单年份冲突，请核对各来源的 TMDB 编号与年份")
	}
	if blocked {
		return Preview{}, errors.New("请检查接收设置、片单时效、年份与对方授权")
	}
	if len(v.Dirs) == 0 {
		return v, errors.New("请配置接收目录")
	}
	if host == nil || scope == "" {
		return v, errors.New("请先选择本机媒体库")
	}
	v.binding = fingerprint([]any{version, scope, id, policyID(peer, p), t.Year})
	if !resolve {
		return v, nil
	}
	if err := host.checkTitle(ctx, ids, id, exists); err != nil {
		return v, err
	}
	var err error
	v.Files, err = n.readManifest(ctx, peer, p, id)
	if err != nil {
		return v, fmt.Errorf("获取授权清单失败 · %w", err)
	}
	if err := validateFormats(v.Files, formats); err != nil {
		return v, err
	}
	ordered(v.Files)
	v.raw = fingerprint([]any{v.Files, v.binding, v.Dirs})
	if err := v.classifyFiles(have, b.Episodes[id], exists); err != nil && !(joint && errors.Is(err, errNoGaps)) {
		return v, err
	}
	ordered(v.Files)
	for _, f := range v.Files {
		v.Total += f.Size
	}
	v.Digest = fingerprint([]any{v.raw, v.Files})
	return v, nil
}
func result(w http.ResponseWriter, msg string) { render(w, "message", msg) }

const (
	selectionLimit = 500 // Direct queue submissions contain only IDs and preferences.
	batchLimit     = 30  // Worker jobs and manual retry previews resolve manifests.
)

type batchPreview struct {
	Items   []Preview
	Skipped []string
}

// Keep original manifest indexes even when a retry contains gaps. Reapply this
// restriction at submit time so a retry can't pick up a different version.
func (s *taskStore) remaining(v *Preview, previous string) error {
	s.mu.Lock()
	prior := s.list[previous]
	s.mu.Unlock()
	if !prior.CanRetry() {
		return errors.New("原任务已不可重试，请刷新任务页")
	}
	for _, item := range prior.Works {
		if item.ID != v.ID || item.Peer != v.Peer || v.Dirs[item.Label] != item.Dir {
			continue
		}
		remaining := map[Video]bool{}
		if item.unresolved() && item.QueueScope == v.binding {
			for _, f := range v.Files {
				if item.matches(f) {
					remaining[f] = true
				}
			}
		}
		for _, f := range item.Held {
			remaining[f] = true
		}
		for _, f := range item.Files {
			if f.State != "已核验" && v.From(f.Video) == f.Peer {
				remaining[f.Video] = true
			}
		}
		v.Total = 0
		for i, f := range v.Files {
			if remaining[f] {
				v.FileIndex = append(v.FileIndex, i)
				v.Total += f.Size
			}
		}
		v.Files = slices.DeleteFunc(v.Files, func(f Video) bool { return !remaining[f] })
		if len(v.Files) == 0 {
			return errors.New("没有仍匹配原任务的剩余文件，请回到补库核对")
		}
		v.Default, v.Previous = item.Label, previous
		return nil
	}
	return errors.New("原接收目录或好友已变更，请重新选择来源")
}

// List each retry directory only once, and release its entries before the next.
func (n *node) markExisting(ctx context.Context, items []Preview) error {
	byDir := map[string][]*Preview{}
	for i := range items {
		v := &items[i]
		dir := v.Dirs[v.Default]
		byDir[dir] = append(byDir[dir], v)
	}
	n.mu.RLock()
	d := n.receiver
	n.mu.RUnlock()
	if d == nil {
		return errors.New("请先配置接收")
	}
	for dir, group := range byDir {
		entries, err := d.List(ctx, dir)
		if err != nil {
			return err
		}
		names := map[string]bool{}
		for _, x := range entries {
			names[foldedName(x.Name)] = true
		}
		for _, v := range group {
			v.Existing = map[string]bool{}
			for _, file := range v.Files {
				v.Existing[file.Name] = names[foldedName(v.Target(file))] || names[foldedName(file.Name)]
			}
		}
	}
	return nil
}

func (n *node) transfer(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
	if err := r.ParseForm(); err != nil {
		result(w, "提交过大，请减少选择数量")
		return
	}
	f := r.PostForm
	submit := r.URL.Path == "/receive"
	direct := r.URL.Path == "/queue"
	ids, peers := f["id"], f["peer"]
	if !submit && len(ids) == 0 {
		for _, choice := range f["choice"] {
			peer, id, ok := strings.Cut(choice, ":")
			if !ok {
				result(w, "请选择有效的作品和来源")
				return
			}
			ids = append(ids, id)
			peers = append(peers, peer)
		}
	}
	previous, qualities := f["previous"], f["quality"]
	limit := batchLimit
	if direct {
		limit = selectionLimit
	}
	if direct && (len(previous) > 0 || len(qualities) != len(ids) || len(f["target"]) > 1) || len(ids) == 0 || len(ids) > limit || len(peers) != len(ids) ||
		len(previous) > 0 && (len(previous) != len(ids) || slices.Contains(previous, "")) ||
		len(qualities) > 1 && len(qualities) != len(ids) ||
		submit && (len(f["digest"]) != len(ids) || len(f["target"]) != len(ids)) {
		result(w, fmt.Sprintf("请选择 1–%d 部作品，每部选择一位好友", limit))
		return
	}
	rule := n.versionRule()
	var batch batchPreview
	j := Job{Key: key(), Created: time.Now(), State: "排队中"}
	seen := map[string]bool{}
	targets := map[string]bool{}
	total := 0
	for i, id := range ids {
		if seen[id] {
			result(w, "同一作品请选择一个来源")
			return
		}
		seen[id] = true
		// An explicitly omitted row keeps its position in every form array.
		if submit && f.Has(fmt.Sprintf("omit_%d", i)) {
			continue
		}
		q := f.Get("quality")
		if len(qualities) > 1 {
			q = qualities[i]
		}
		if direct && strings.Contains(peers[i], ",") {
			result(w, "请先预览联合补集")
			return
		}
		if len(previous) > 0 {
			n.tasks.mu.Lock()
			for _, work := range n.tasks.list[previous[i]].Works {
				if work.ID == id && work.Peer == peers[i] {
					q = work.Quality
					break
				}
			}
			n.tasks.mu.Unlock()
		}
		v, err := n.buildPlan(r.Context(), id, peers[i], !direct, q, rule)
		if direct {
			if err != nil {
				result(w, fmt.Sprintf("《%s》 · %s", cmp.Or(v.Name, id), err))
				return
			}
			q := qualities[i]
			switch q {
			case "", "4K", "1080p", "720p", "未知":
			default:
				result(w, "请选择有效的画质")
				return
			}
			label := cmp.Or(f.Get("target"), v.Default)
			dir := v.Dirs[label]
			if !browseDir(dir) {
				result(w, "请先选择接收目录，或在设置中指定默认目录")
				return
			}
			j.Works = append(j.Works, Work{ID: id, Name: v.Name, Peer: v.Peer, Label: label, Dir: dir, QueueScope: v.binding, Quality: q, Rule: rule})
			continue
		}
		if err == nil && len(previous) > 0 {
			err = n.tasks.remaining(&v, previous[i])
		}
		if err != nil {
			if submit || len(ids) == 1 || r.Context().Err() != nil {
				result(w, err.Error())
				return
			}
			// Only previews may be partial. Never queue a partial submission.
			n.mu.RLock()
			title := n.peers[peers[i]].Titles[id].Name
			n.mu.RUnlock()
			batch.Skipped = append(batch.Skipped, fmt.Sprintf("《%s》 · %s · %s", cmp.Or(title, id), peers[i], err))
			continue
		}
		total += len(v.Files)
		if total > 1500 {
			result(w, "本批文件数超过 1500，请拆分")
			return
		}
		if !submit {
			v.Quality = q
			batch.Items = append(batch.Items, v)
			continue
		}
		label := f["target"][i]
		dir := v.Dirs[label]
		if v.Digest != f["digest"][i] || !browseDir(dir) {
			result(w, "目录或文件清单已变化，请重新预览")
			return
		}
		work := Work{ID: id, Name: v.Name, Peer: v.Peer, Label: label, Dir: dir, Digest: v.Digest, Raw: v.raw, Rule: rule, Quality: q}
		for k, file := range v.Files {
			if len(v.FileIndex) > 0 {
				k = v.FileIndex[k]
			}
			if !f.Has(fmt.Sprintf("file_%d_%d", i, k)) {
				continue
			}
			key := foldedName(path.Join(dir, v.Target(file)))
			if targets[key] {
				result(w, "批次内存在同名目标，请检查目录")
				return
			}
			targets[key] = true
			work.Files = append(work.Files, TaskFile{Video: file, Peer: v.From(file), Target: v.Target(file), State: "未执行"})
		}
		if len(work.Files) == 0 {
			result(w, "请为每部作品至少选择一个文件")
			return
		}
		j.Works = append(j.Works, work)
	}
	if direct {
		if err := n.enqueue(j); err != nil {
			result(w, err.Error())
			return
		}
		render(w, "queued", struct {
			Key     string
			IDs     []string
			Batches int
		}{j.Key, ids, (len(ids) + batchLimit - 1) / batchLimit})
		return
	}
	if !submit {
		if len(previous) > 0 && len(batch.Items) > 0 {
			if err := n.markExisting(r.Context(), batch.Items); err != nil {
				result(w, err.Error())
				return
			}
		}
		render(w, "preview", batch)
		return
	}
	if len(j.Works) == 0 {
		result(w, "请至少选择一个文件")
		return
	}
	if e := n.enqueue(j); e != nil {
		result(w, e.Error())
		return
	}
	w.Header().Set("HX-Redirect", "/tasks#job-"+j.Key)
	w.WriteHeader(http.StatusOK)
}

// Bind one direct selection immediately before use. There is no eager
// download of a batch of manifests or second round of identical requests.
func (w *Work) resolve(v Preview) error {
	if v.binding != w.QueueScope || v.Dirs[w.Label] != w.Dir {
		return errors.New("来源或目录发生变化，请重新核对")
	}
	for _, f := range v.Held {
		if w.matches(f) {
			w.Held = append(w.Held, f)
		}
	}
	for _, f := range w.selectFiles(v.Files) {
		w.Files = append(w.Files, TaskFile{Video: f, Peer: v.From(f), Target: v.Target(f), State: "未执行"})
	}
	if len(w.Files) == 0 {
		if len(w.Held) > 0 {
			return errUncertain
		}
		return errors.New("没有符合画质或大小限制的文件")
	}
	w.Digest, w.Raw = v.Digest, v.raw
	return nil
}
