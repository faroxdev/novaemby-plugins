package main

import (
	"errors"
	"path"
	"regexp"
	"slices"
	"strings"
)

var movieTag = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])tmdb(?:id)?[._ =:#-]*([0-9]+)(?:\b|$)`)
var errNoGaps = errors.New("没有明确匹配的缺集，请重新核对片单")
var errUncertain = errors.New("文件编号或分集无法确认，请核对源文件和本机版本")

// Only the destination changes. Peer verification is bound to the original
// name, byte count and SHA1, and must never see our local naming convention.
func targetName(id, name string) string {
	source := name
	name = strings.ReplaceAll(name, ":", "-")
	if !strings.HasPrefix(id, "movie/") {
		return name
	}
	number := strings.TrimPrefix(id, "movie/")
	tags := movieTag.FindAllStringSubmatch(source, -1)
	for _, tag := range tags {
		if tag[1] != number {
			return ""
		}
	}
	if len(tags) > 0 {
		return name
	}
	ext := path.Ext(name)
	out := strings.TrimSuffix(name, ext) + " {tmdb-" + number + "}" + ext
	if len(out) > 255 {
		return ""
	}
	return out
}
func (v Preview) Target(f Video) string { return targetName(v.ID, f.Name) }

// Keep unnumbered, multi-episode and conflicting files visible, but never
// infer a season or episode from the sort order or an absolute episode count.
func (v *Preview) classifyFiles(have, offered []int, present bool) error {
	tv := strings.HasPrefix(v.ID, "tv/")
	var clear []Video
	for _, f := range v.Files {
		if tv {
			ep := episodeOf(f.Name)
			if _, exists := slices.BinarySearch(have, ep); present && exists && ep != 0 {
				continue
			}
			_, listed := slices.BinarySearch(offered, ep)
			if ep == 0 || (present && len(have) == 0) || ((present || len(offered) > 0) && !listed) {
				v.Held = append(v.Held, f)
				continue
			}
		} else if v.Target(f) == "" {
			v.Held = append(v.Held, f)
			continue
		}
		clear = append(clear, f)
	}
	v.Files = clear
	if len(clear) == 0 {
		if len(v.Held) > 0 {
			return errUncertain
		}
		return errNoGaps
	}
	return nil
}
