package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

// This adapter deliberately does not expose the dynamic library write APIs.
type catalogRPC interface {
	ListMediaCatalog(context.Context, sdk.CatalogListRequest) (*sdk.CatalogListResponse, error)
	Item(context.Context, string) (*sdk.Item, error)
	MatchExternalItems(context.Context, []sdk.ExternalMatchQuery) (*sdk.ExternalMatchResponse, error)
}

type sdkCatalog struct{ host catalogRPC }

var errNativeRead = errors.New("无法读取宿主媒体目录，请检查插件授权、所选库和宿主版本")
var errNativeScope = errors.New("宿主返回的媒体库或条目不符合选择范围，已停止同步")

func (s sdkCatalog) reader(ids, fileIDs []string) catalogBrowse {
	return func(ctx context.Context, kind string, report scanReport, visit func(catalogItem)) error {
		if len(ids) == 0 {
			return errNativeScope
		}
		req := sdk.CatalogListRequest{LibraryIDs: ids, Types: []string{kind}, Limit: 200, IncludeMediaInfo: len(fileIDs) > 0 && kind != "Series"}
		if report != nil {
			report(kind, 0, 0)
		}
		seen := map[string]bool{}
		// Episode numbers require individual host calls. Keep these serial
		// and pace fast hosts so playback and other plugins get time too.
		var burst time.Time
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			page, err := s.host.ListMediaCatalog(ctx, req)
			if err != nil || page == nil {
				return errNativeRead
			}
			if len(page.Items) > req.Limit || page.HasMore && (len(page.Items) == 0 || page.NextCursor <= req.Cursor) {
				return errors.New("宿主分页游标异常，已停止同步")
			}
			for _, item := range page.Items {
				if err := ctx.Err(); err != nil {
					return err
				}
				if kind == "Episode" && len(seen)%50 == 0 {
					if delay := 100*time.Millisecond - time.Since(burst); delay > 0 {
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(delay):
						}
					}
					burst = time.Now()
				}
				if item.ID == "" || seen[item.ID] || item.Type != kind || !slices.Contains(ids, item.LibraryID) {
					return errNativeScope
				}
				seen[item.ID] = true
				x := catalogItem{ID: item.ID, Name: item.Name, Path: item.Path, Year: item.Year, LibraryID: item.LibraryID}
				if req.IncludeMediaInfo && slices.Contains(fileIDs, item.LibraryID) {
					x.IndexFiles = true
					for _, v := range item.MediaSources {
						x.Versions = append(x.Versions, v.Path)
					}
				}
				if kind == "Episode" {
					// The batch summary omits SeriesID and season/episode numbers.
					// Only the optional episode pass needs a detail RPC.
					d, err := s.host.Item(ctx, item.ID)
					if err != nil || d == nil {
						return errors.New("读取单集详情失败，请在宿主扫库完成后重试")
					}
					if d.ID != item.ID || d.LibraryID != item.LibraryID || d.Type != kind {
						return errNativeScope
					}
					x.SeriesID = d.SeriesID
					// Some hosts only populate the path in the paged summary.
					if d.Path != "" {
						x.Path = d.Path
					}
					if d.SeasonNumber != nil {
						x.Season = *d.SeasonNumber
					}
					if d.EpisodeNumber != nil {
						x.Episode = *d.EpisodeNumber
					}
					if d.EpisodeNumberEnd != nil {
						x.EpisodeEnd = *d.EpisodeNumberEnd
					}
				} else {
					for k, v := range item.ProviderIDs {
						if strings.EqualFold(k, "tmdb") {
							x.TMDB = v
						}
					}
				}
				visit(x)
			}
			if report != nil {
				report(kind, len(seen), 0)
			}
			if !page.HasMore {
				return ctx.Err()
			}
			req.Cursor = page.NextCursor
		}
	}
}

// Verify a candidate against the live host before preview, submission and
// execution. For a missing episode, the series must already be present.
func (s sdkCatalog) checkTitle(ctx context.Context, ids []string, id string, present bool) error {
	if len(ids) == 0 || !validID.MatchString(id) {
		return errNativeScope
	}
	kind, tmdb, _ := strings.Cut(id, "/")
	typ := "Movie"
	if kind == "tv" {
		typ = "Series"
	}
	q := sdk.ExternalMatchQuery{Key: id, Type: typ, TMDB: tmdb, LibraryIDs: ids}
	out, err := s.host.MatchExternalItems(ctx, []sdk.ExternalMatchQuery{q})
	if err != nil || out == nil || len(out.Results) != 1 || out.Results[0].Key != id {
		return errors.New("无法通过宿主核对本机片库，已停止接收")
	}
	r := out.Results[0]
	switch r.Status {
	case "unmatched":
		if !present {
			return nil
		}
	case "matched":
		if r.Match != nil && (!slices.Contains(ids, r.Match.LibraryID) || r.Match.Type != typ) {
			return errNativeScope
		}
		if present && kind == "tv" {
			return nil
		}
	default:
		return errors.New("宿主返回多个候选或编号冲突，请先核对本机版本")
	}
	return errors.New("本机片库已变化，请刷新片单后重新预览")
}
