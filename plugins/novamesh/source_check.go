package main

import (
	"context"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"
)

type sourceCheck struct {
	Name, Kind, Status, Dir string
	Candidate               Mapping
	Files, Hashes           int
	Valid                   bool
}
type sourceReport struct {
	Samples              []sourceCheck
	Ready, Files, Hashes int
}

// Translate a local path only for a read-only spot check. A suggestion is
// never added to allowed roots or grants. Ambiguous anchors require a rule.
func probeDir(p Profile, local string) (string, Mapping) {
	if !browseDir(local) {
		return "", Mapping{}
	}
	if d := mapDir(p, local); d != "" {
		return d, Mapping{}
	}
	parts := strings.Split(strings.TrimPrefix(local, "/"), "/")
	var hit Mapping
	var out string
	for i, seg := range parts {
		for _, root := range p.Roots {
			if seg != path.Base(root) || i+1 >= len(parts) {
				continue
			}
			target := path.Join(root, strings.Join(parts[i+1:], "/"))
			if !cleanDir(target) || !under(p.Roots, target) {
				continue
			}
			if out != "" && out != target {
				return "", Mapping{}
			}
			hit = Mapping{"/" + strings.Join(parts[:i+1], "/"), root}
			out = target
		}
	}
	return out, hit
}

func sampleSource(ctx context.Context, d DirectoryReader, p Profile, own Library, id string) sourceCheck {
	tv := strings.HasPrefix(id, "tv/")
	s := sourceCheck{Name: own.Titles[id].Name, Kind: "电影", Status: "没有匹配的本机路径"}
	if tv {
		s.Kind = "剧集"
	}
	dirs := slices.Clone(own.paths[id])
	slices.SortFunc(dirs, func(a, b string) int {
		if v := strings.Count(b, "/") - strings.Count(a, "/"); v != 0 {
			return v
		}
		return strings.Compare(a, b)
	})
	for _, dir := range dirs {
		s.Dir, s.Candidate = probeDir(p, dir)
		if s.Dir != "" {
			break
		}
	}
	if s.Dir == "" {
		return s
	}
	entries, err := d.List(ctx, s.Dir)
	if err != nil {
		s.Status = err.Error()
		return s
	}
	if tv {
		var seasons []string
		for _, x := range entries {
			lower := strings.ToLower(x.Name)
			if !x.Forbidden && x.Directory && strings.HasPrefix(lower, "season ") && lower != "season 00" && lower != "season 0" && path.Base(x.Name) == x.Name && under(p.Roots, path.Join(s.Dir, x.Name)) {
				seasons = append(seasons, x.Name)
			}
		}
		if len(seasons) > 0 {
			slices.Sort(seasons)
			s.Dir = path.Join(s.Dir, seasons[0])
			entries, err = d.List(ctx, s.Dir)
			if err != nil {
				s.Status = err.Error()
				return s
			}
		}
	}
	for _, x := range entries {
		if !x.Directory && x.FileType == 1 && videoExt.MatchString(x.Name) {
			s.Files++
			if !x.Forbidden && hashRE.MatchString(strings.ToUpper(x.Hashes[2])) {
				s.Hashes++
			}
		}
	}
	_, err = videosInDir(s.Dir, entries)
	if err != nil {
		s.Status = err.Error()
		return s
	}
	s.Valid = true
	s.Status = "清单可用"
	return s
}

func (n *node) checkSources(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("peer")
	n.mu.RLock()
	d, own, other, p := n.source, n.own, n.peers[name], n.cfg.prefs
	match := n.comparison(name)
	bad := n.status[n.cfg.Name] != "" || n.status[name] != ""
	n.mu.RUnlock()
	if d == nil {
		result(w, "请先配置 CD2 只读连接")
		return
	}
	if bad || stale(own) || stale(other) || len(other.Titles) == 0 || len(own.Titles) == 0 {
		result(w, "两边片单就绪后再检查")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()
	if len(p.Roots) == 0 {
		roots, err := d.List(ctx, "/")
		if err != nil {
			result(w, err.Error())
			return
		}
		for _, x := range roots {
			if !x.Forbidden && (x.Directory || x.FileType == 0) && path.Base(x.Name) == x.Name && x.Name != "" && browseDir("/"+x.Name) {
				p.Roots = append(p.Roots, "/"+x.Name)
			}
		}
	}
	var ids []string
	for id, v := range match.Give {
		if len(v) == 0 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	var report sourceReport
	nums := map[string]int{}
	for _, id := range ids {
		kind, _, _ := strings.Cut(id, "/")
		if nums[kind] >= 3 {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		nums[kind]++
		s := sampleSource(ctx, d, p, own, id)
		if s.Valid {
			report.Ready++
		}
		report.Files += s.Files
		report.Hashes += s.Hashes
		report.Samples = append(report.Samples, s)
	}
	views.ExecuteTemplate(w, "sourceReport", report)
}
