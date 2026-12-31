package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Snapshot the rule on admission. A settings change must not silently
// change the files selected by work already in the queue.
type VersionRule struct {
	Best                            bool
	Order, Range, Edition, Priority string
	MaxGiB                          int64
}

func (r VersionRule) Resolutions() string { return cmp.Or(r.Order, "4K 1080p 720p 未知") }
func splitWords(s string) []string {
	return strings.Fields(strings.NewReplacer(",", " ", "，", " ", "、", " ").Replace(s))
}
func readRule(f url.Values) (VersionRule, error) {
	r := VersionRule{Best: f.Has("best"), Range: f.Get("range"), Edition: f.Get("edition")}
	names := splitWords(f.Get("priority"))
	for i, k := range names {
		if !slug.MatchString(k) || slices.Contains(names[:i], k) {
			return r, errors.New("好友顺序请用不重复的主机名，以空格分隔")
		}
	}
	r.Priority = strings.Join(names, " ")
	order := splitWords(f.Get("order"))
	if len(order) != 4 {
		return r, errors.New("请按优先顺序填写 4K、1080p、720p、未知，各一次")
	}
	for _, x := range []string{"4K", "1080p", "720p", "未知"} {
		if !slices.Contains(order, x) {
			return r, errors.New("请检查画质顺序，四种画质应各出现一次")
		}
	}
	r.Order = strings.Join(order, " ")
	size, err := strconv.ParseInt(cmp.Or(f.Get("maxGiB"), "0"), 10, 32)
	if err != nil || size < 0 || size > 262144 || !slices.Contains([]string{"", "HDR", "DV", "SDR"}, r.Range) || !slices.Contains([]string{"", "REMUX", "WEB-DL", "BluRay"}, r.Edition) {
		return r, errors.New("请核对单文件大小及版本偏好")
	}
	r.MaxGiB = size
	return r, nil
}
func rank(order []string, x string) int {
	if i := slices.Index(order, x); i >= 0 {
		return i
	}
	return len(order)
}
func sortPeers(names []string, priority string) {
	order := strings.Fields(priority)
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(rank(order, a), rank(order, b)), strings.Compare(a, b))
	})
}

var versionTags = map[string]*regexp.Regexp{
	"HDR":    regexp.MustCompile(`(?i)(^|[^a-z0-9])hdr(10(plus|\+)?)?($|[^a-z0-9])`),
	"DV":     regexp.MustCompile(`(?i)(^|[^a-z0-9])(dv|dovi|dolby[ ._-]*vision)($|[^a-z0-9])`),
	"SDR":    regexp.MustCompile(`(?i)(^|[^a-z0-9])sdr($|[^a-z0-9])`),
	"REMUX":  regexp.MustCompile(`(?i)(^|[^a-z0-9])remux($|[^a-z0-9])`),
	"WEB-DL": regexp.MustCompile(`(?i)(^|[^a-z0-9])web[ ._-]*dl($|[^a-z0-9])`),
	"BluRay": regexp.MustCompile(`(?i)(^|[^a-z0-9])blu[ ._-]*ray($|[^a-z0-9])`),
}

func (r VersionRule) score(name string) int {
	score := 4 * rank(strings.Fields(r.Resolutions()), quality(name))
	if re := versionTags[r.Range]; re != nil && !re.MatchString(name) {
		score += 2
	}
	if re := versionTags[r.Edition]; re != nil && !re.MatchString(name) {
		score++
	}
	return score
}
func (r VersionRule) accepts(f Video, q string) bool {
	return (r.MaxGiB == 0 || f.Size <= r.MaxGiB<<30) && (q == "" || quality(f.Name) == q)
}

type choice struct {
	video Video
	peer  string
	score int
}

func (r VersionRule) pick(best map[int]choice, id, peer string, f Video) {
	k := 0
	if strings.HasPrefix(id, "tv/") {
		k = episodeOf(f.Name)
		if k == 0 {
			return
		}
	}
	score := r.score(f.Name)
	if old, ok := best[k]; !ok || score < old.score {
		best[k] = choice{f, peer, score}
	}
}
func (w Work) selectFiles(files []Video) []Video {
	var out []Video
	best := map[int]choice{}
	for _, f := range files {
		if !w.matches(f) {
			continue
		}
		if !w.Rule.Best {
			out = append(out, f)
			continue
		}
		w.Rule.pick(best, w.ID, w.Peer, f)
	}
	for _, entry := range best {
		out = append(out, entry.video)
	}
	ordered(out)
	return out
}
func (v Preview) From(f Video) string { return v.owners[f] }
func (v Preview) live(c Config) bool {
	if v.senders == nil {
		return c.Peers[v.Peer] == v.source
	}
	for name, p := range v.senders {
		if p == nil || c.Peers[name] != p {
			return false
		}
	}
	return true
}
func (n *node) verificationFor(v Preview) pieceFetcher {
	if v.senders == nil {
		return n.fetchVerification(v)
	}
	return func(ctx context.Context, q verifyRequest) ([]byte, string, error) {
		peer := v.From(q.File)
		return n.fetchVerification(Preview{ID: v.ID, Peer: peer, source: v.senders[peer]})(ctx, q)
	}
}

// Commas cannot occur in a peer alias. Joint selections are previewed and
// confirmed explicitly, with one receiver directory for the entire series.
func (n *node) buildPlan(ctx context.Context, id, peers string, resolve bool, q string, rule VersionRule) (Preview, error) {
	if !strings.Contains(peers, ",") {
		v, err := n.transferPlan(ctx, id, peers, resolve)
		if err == nil && resolve && rule.MaxGiB > 0 {
			v.Total = 0
			v.Files = slices.DeleteFunc(v.Files, func(f Video) bool {
				if !rule.accepts(f, "") {
					return true
				}
				v.Total += f.Size
				return false
			})
			if len(v.Files) == 0 {
				err = errors.New("没有符合大小限制的文件")
			}
			v.Digest = fingerprint([]any{v.Digest, rule.MaxGiB})
		}
		return v, err
	}
	v := Preview{ID: id, Peer: peers, Quality: q, senders: map[string]*Peer{}, owners: map[Video]string{}}
	names := strings.Split(peers, ",")
	if !strings.HasPrefix(id, "tv/") || len(names) > 12 {
		return v, errors.New("联合补集仅支持同一部剧的 2 至 12 位好友")
	}
	sortPeers(names, rule.Priority)
	best := map[int]choice{}
	var raw, scope []string
	for _, name := range names {
		if !slug.MatchString(name) || v.senders[name] != nil {
			return v, invalid
		}
		p, err := n.sourcePlan(ctx, id, name, resolve, true)
		if err != nil {
			return v, fmt.Errorf("%s · %w", name, err)
		}
		if v.Name == "" {
			v.Name, v.Default, v.Dirs = p.Name, p.Default, p.Dirs
		}
		v.senders[name] = p.source
		raw = append(raw, p.raw)
		scope = append(scope, p.binding)
		for _, file := range p.Files {
			if rule.accepts(file, q) {
				rule.pick(best, id, name, file)
			}
		}
	}
	v.binding = fingerprint(scope)
	if !resolve {
		return v, nil
	}
	if len(best) == 0 {
		return v, errors.New("联合补集没有符合画质与大小要求的文件")
	}
	if len(best) > 500 {
		return v, errors.New("联合补集超过 500 集，请分来源处理")
	}
	for _, x := range best {
		v.Files = append(v.Files, x.video)
		v.owners[x.video] = x.peer
		v.Total += x.video.Size
	}
	ordered(v.Files)
	v.raw = fingerprint([]any{raw, rule, q})
	owners := make([]string, len(v.Files))
	for i, f := range v.Files {
		owners[i] = v.From(f)
	}
	v.Digest = fingerprint([]any{v.raw, v.Files, owners})
	return v, nil
}
func (r Row) Joint() string {
	if r.Conflict || !strings.HasPrefix(r.ID, "tv/") {
		return ""
	}
	var names []string
	for _, src := range r.Sources {
		if src.Allowed && len(src.Missing) > 0 {
			names = append(names, src.Name)
		}
	}
	if len(names) < 2 {
		return ""
	}
	return strings.Join(names, ",")
}
func (n *node) versionRule() VersionRule {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg.prefs.Rule
}
func (n *node) saveRule(w http.ResponseWriter, r *http.Request) {
	rule, err := readRule(r.PostForm)
	if err == nil {
		n.mu.Lock()
		p := n.cfg.prefs
		p.Rule = rule
		err = n.cfg.saveProfile(p)
		n.mu.Unlock()
	}
	if err != nil {
		result(w, err.Error())
		return
	}
	result(w, "已保存版本偏好，新提交的任务将使用这些规则。")
}
