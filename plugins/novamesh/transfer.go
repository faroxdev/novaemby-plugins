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
	ID, Name, Peer, Digest, Default, Quality, Previous string
	Files                                              []Video
	Total                                              int64
	Dirs                                               map[string]string
	Existing                                           map[string]bool
	FileIndex                                          []int
	binding                                            string
	source                                             *Peer
}

func (n *node) plan(ctx context.Context, id, peer string) (Preview, error) {
	return n.transferPlan(ctx, id, peer, true)
}

func (n *node) transferPlan(ctx context.Context, id, peer string, resolve bool) (Preview, error) {
	n.mu.RLock()
	l, b, p := n.own, n.peers[peer], n.cfg.Peers[peer]
	t, ok := b.Titles[id]
	local, exists := l.Titles[id]
	extra, arrived := n.arrivals[id]
	have := mergeEpisodes(l.Episodes[id], extra)
	exists = exists || arrived
	blocked := n.status[peer] != "" || n.receiver == nil || n.status[n.cfg.Name] != "" || stale(l) || stale(b) || len(l.Titles) == 0 || p == nil || p.URL == "" || !ok || !b.Offers[id] || !validID.MatchString(id) || conflict(local, t)
	for _, other := range n.peers {
		if conflict(other.Titles[id], t) {
			blocked = true
		}
	}
	pref := n.cfg.policy(peer)
	label := cmp.Or(pref.Movie, n.cfg.prefs.Movie)
	if strings.HasPrefix(id, "tv/") {
		label = cmp.Or(pref.TV, n.cfg.prefs.TV)
	}
	v := Preview{ID: id, Name: t.Name, Peer: peer, Dirs: n.cfg.Destinations, Default: label, source: p}
	version := n.receiverVersion
	host, ids := n.hostCatalog, n.cfg.prefs.LibraryIDs
	scope := n.binding(localSource)
	n.mu.RUnlock()
	if arrived && len(diffEpisodes(have, b.Episodes[id])) == 0 {
		return v, errors.New("作品已入库或已无缺集，请刷新差异")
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
	if err := remote(ctx, p, "/v1/manifest?id="+id, &v.Files); err != nil {
		return v, fmt.Errorf("获取授权清单失败，请刷新片单或请好友核对授权 · %w", err)
	}
	if e := validate(v.Files); e != nil {
		return v, e
	}
	if strings.HasPrefix(id, "tv/") {
		v.Files = slices.DeleteFunc(v.Files, func(f Video) bool { return ambiguousEpisode(f.Name) })
		if len(v.Files) == 0 {
			return v, errors.New("已跳过合并或集号不明确的文件，没有可选的单集")
		}
	}
	if exists {
		filtered, e := filesForGap(have, b.Episodes[id], v.Files)
		if e != nil {
			return v, e
		}
		v.Files = filtered
	}
	ordered(v.Files)
	for _, f := range v.Files {
		v.Total += f.Size
	}
	v.Digest = fingerprint([]any{v.Files, version, scope, id, policyID(peer, p), v.Dirs})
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
		for _, f := range item.Files {
			if f.State != "已核验" {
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
			names[strings.ToLower(x.Name)] = true
		}
		for _, v := range group {
			v.Existing = map[string]bool{}
			for _, file := range v.Files {
				v.Existing[file.Name] = names[strings.ToLower(file.Name)]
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
		v, err := n.transferPlan(r.Context(), id, peers[i], !direct)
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
			if label == "" && len(v.Dirs) == 1 {
				for key := range v.Dirs {
					label = key
				}
			}
			dir := v.Dirs[label]
			if !browseDir(dir) {
				result(w, "请先选择接收目录，或在设置中指定默认目录")
				return
			}
			j.Works = append(j.Works, Work{ID: id, Name: v.Name, Peer: v.Peer, Label: label, Dir: dir, QueueScope: v.binding, Quality: q})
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
			v.Quality = f.Get("quality")
			if len(qualities) > 1 {
				v.Quality = qualities[i]
			}
			batch.Items = append(batch.Items, v)
			continue
		}
		label := f["target"][i]
		dir := v.Dirs[label]
		if v.Digest != f["digest"][i] || !browseDir(dir) {
			result(w, "目录或文件清单已变化，请重新预览")
			return
		}
		work := Work{ID: id, Name: v.Name, Peer: v.Peer, Label: label, Dir: dir, Digest: v.Digest}
		for k, file := range v.Files {
			if len(v.FileIndex) > 0 {
				k = v.FileIndex[k]
			}
			if !f.Has(fmt.Sprintf("file_%d_%d", i, k)) {
				continue
			}
			key := strings.ToLower(path.Join(dir, file.Name))
			if targets[key] {
				result(w, "批次内存在同名目标，请检查目录")
				return
			}
			targets[key] = true
			work.Files = append(work.Files, TaskFile{Video: file, State: "未执行"})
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

// Resolve all destinations before writing anything. Reuse the first plan and
// check the rest again just before copying, as earlier transfers may take time.
func (n *node) prepareQueued(ctx context.Context, j *Job) (Preview, error) {
	var first Preview
	targets := map[string]bool{}
	total := 0
	for i := range j.Works {
		w := &j.Works[i]
		v, err := n.plan(ctx, w.ID, w.Peer)
		if err != nil {
			return first, w.failed(err)
		}
		if v.binding != w.QueueScope || v.Dirs[w.Label] != w.Dir {
			return first, w.failed(errors.New("来源或目录发生变化，已停止"))
		}
		total += len(v.Files)
		if total > 1500 {
			return first, w.failed(errors.New("本批文件数超过 1500，请拆分"))
		}
		var files []TaskFile
		for _, f := range v.Files {
			if !w.matches(f) {
				continue
			}
			key := strings.ToLower(path.Join(w.Dir, f.Name))
			if targets[key] {
				return first, w.failed(errors.New("批次内存在同名目标，请检查目录"))
			}
			targets[key] = true
			files = append(files, TaskFile{Video: f, State: "未执行"})
		}
		if len(files) == 0 {
			return first, w.failed(errors.New("没有符合所选画质的文件"))
		}
		w.Files, w.Digest = files, v.Digest
		if i == 0 {
			first = v
		}
		if err := n.tasks.update(*j); err != nil {
			return first, err
		}
	}
	return first, nil
}
