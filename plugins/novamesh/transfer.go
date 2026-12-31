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
	ID, Name, Peer, Digest, Default, Quality string
	Files                                    []Video
	Total                                    int64
	Dirs                                     map[string]string
	Existing                                 map[string]bool
	FileIndex                                []int
	source                                   *Peer
}

func (n *node) plan(ctx context.Context, id, peer string) (Preview, error) {
	n.mu.RLock()
	l, b, p := n.own, n.peers[peer], n.cfg.Peers[peer]
	t, ok := b.Titles[id]
	local, exists := l.Titles[id]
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
	if blocked {
		return Preview{}, errors.New("请检查接收设置、片单时效、年份与对方授权")
	}
	if len(v.Dirs) == 0 {
		return v, errors.New("请配置接收目录")
	}
	if host == nil || scope == "" {
		return v, errors.New("请先选择本机媒体库")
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
		filtered, e := filesForGap(l.Episodes[id], b.Episodes[id], v.Files)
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
func (n *node) transfer(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
	if err := r.ParseForm(); err != nil {
		result(w, "提交过大，请减少选择数量")
		return
	}
	f := r.PostForm
	submit := r.URL.Path == "/receive"
	ids, peers := f["id"], f["peer"]
	if !submit && len(ids) == 0 {
		for _, choice := range f["choice"] {
			peer, id, ok := strings.Cut(choice, ":")
			if ok {
				ids = append(ids, id)
				peers = append(peers, peer)
			}
		}
	}
	if len(ids) == 0 || len(ids) > 30 || len(peers) != len(ids) || submit && (len(f["digest"]) != len(ids) || len(f["target"]) != len(ids)) {
		result(w, "请选择 1–30 部作品，每部选择一位好友")
		return
	}
	var previews []Preview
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
		v, e := n.plan(r.Context(), id, peers[i])
		if e != nil {
			result(w, e.Error())
			return
		}
		total += len(v.Files)
		if total > 1500 {
			result(w, "本批文件数超过 1500，请拆分")
			return
		}
		if !submit {
			v.Quality = f.Get("quality")
			if old := f.Get("previous"); old != "" {
				n.tasks.mu.Lock()
				prior := n.tasks.list[old]
				n.tasks.mu.Unlock()
				var matched bool
				for _, item := range prior.Works {
					if item.ID == v.ID && item.Peer == v.Peer && v.Dirs[item.Label] == item.Dir {
						matched = true
						// A retry must not silently select other versions, additions, or
						// already verified files which a media manager may have moved.
						remaining := map[Video]bool{}
						for _, f := range item.Files {
							if f.State != "已核验" {
								remaining[f.Video] = true
							}
						}
						for i, f := range v.Files {
							if remaining[f] {
								v.FileIndex = append(v.FileIndex, i)
							}
						}
						v.Files = slices.DeleteFunc(v.Files, func(f Video) bool { return !remaining[f] })
						v.Total = 0
						for _, f := range v.Files {
							v.Total += f.Size
						}
						if len(v.Files) == 0 {
							result(w, "没有仍匹配原任务的剩余文件，请回到补库核对")
							return
						}
						v.Default = item.Label
						n.mu.RLock()
						d := n.receiver
						n.mu.RUnlock()
						if d == nil {
							result(w, "请先配置接收")
							return
						}
						entries, err := d.List(r.Context(), item.Dir)
						if err != nil {
							result(w, err.Error())
							return
						}
						v.Existing = map[string]bool{}
						for _, file := range v.Files {
							for _, x := range entries {
								if strings.EqualFold(x.Name, file.Name) {
									v.Existing[file.Name] = true
								}
							}
						}
					}
				}
				if !matched {
					result(w, "原接收目录或好友已变更，请重新选择来源")
					return
				}
			}
			previews = append(previews, v)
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
	if !submit {
		render(w, "preview", previews)
		return
	}
	if e := n.enqueue(j); e != nil {
		result(w, e.Error())
		return
	}
	w.Header().Set("HX-Redirect", "/tasks#job-"+j.Key)
	w.WriteHeader(http.StatusOK)
}
