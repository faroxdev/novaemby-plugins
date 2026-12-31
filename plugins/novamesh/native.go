package main

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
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
var errMatchConflict = errors.New("宿主返回多个候选或编号冲突，请先核对本机版本")
var errNativeScope = errors.New("宿主返回的媒体库或条目不符合选择范围，已停止同步")

func (s sdkCatalog) reader(ids, fileIDs []string) catalogBrowse {
	return s.readerWithMemo(ids, fileIDs, episodePass{})
}
func (s sdkCatalog) readerWithMemo(ids, fileIDs []string, pass episodePass) catalogBrowse {
	return func(ctx context.Context, kind string, report scanReport, visit func(catalogItem)) error {
		if len(ids) == 0 {
			return errNativeScope
		}
		req := sdk.CatalogListRequest{LibraryIDs: ids, Types: []string{kind}, Limit: 200, IncludeMediaInfo: len(fileIDs) > 0 && kind != "Series"}
		if report != nil {
			report(kind, 0, 0)
		}
		seen := catalogIDs{blocks: map[uint64]uint64{}, other: map[string]bool{}}
		count := 0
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
				if item.ID == "" || item.Type != kind || !slices.Contains(ids, item.LibraryID) || !seen.add(item.ID) {
					return errNativeScope
				}
			}
			for batch := range slices.Chunk(page.Items, 50) {
				if err := ctx.Err(); err != nil {
					return err
				}
				var details []*sdk.Item
				if kind == "Episode" {
					details, err = s.episodeDetails(ctx, batch, pass, &burst)
					if err != nil {
						return err
					}
				}
				for i, item := range batch {
					if err := ctx.Err(); err != nil {
						return err
					}
					x := catalogItem{ID: item.ID, Name: item.Name, Path: item.Path, Year: item.Year, LibraryID: item.LibraryID}
					if req.IncludeMediaInfo && slices.Contains(fileIDs, item.LibraryID) {
						x.IndexFiles = true
						for _, v := range item.MediaSources {
							x.Versions = append(x.Versions, v.Path)
						}
					}
					if kind == "Episode" {
						d := details[i]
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
					count++
				}
			}
			if report != nil {
				report(kind, count, 0)
			}
			if !page.HasMore {
				return ctx.Err()
			}
			req.Cursor = page.NextCursor
		}
	}
}

// Numeric host IDs are usually clustered. A sparse bitmap keeps exact
// overlap detection without retaining a string for every episode.
type catalogIDs struct {
	blocks map[uint64]uint64
	other  map[string]bool
}

func (s catalogIDs) add(id string) bool {
	if n, err := strconv.ParseUint(id, 10, 64); err == nil && (len(id) == 1 || id[0] != '0') {
		block, bit := n/64, uint64(1)<<(n%64)
		if s.blocks[block]&bit != 0 {
			return false
		}
		s.blocks[block] |= bit
		return true
	}
	if s.other[id] {
		return false
	}
	s.other[id] = true
	return true
}

// The SDK list omits the series ID and episode numbers. Fetch a bounded
// window concurrently, but visit it in catalog order on the scanning goroutine.
func (s sdkCatalog) episodeDetails(parent context.Context, batch []sdk.CatalogItem, pass episodePass, burst *time.Time) ([]*sdk.Item, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	out := make([]*sdk.Item, len(batch))
	save := make([]func(*sdk.Item), len(batch))
	missing := false
	for i, item := range batch {
		out[i], save[i] = pass.details(item)
		missing = missing || out[i] == nil
	}
	if !missing {
		return out, parent.Err()
	}
	if delay := 25*time.Millisecond - time.Since(*burst); delay > 0 {
		select {
		case <-parent.Done():
			return nil, parent.Err()
		case <-time.After(delay):
		}
	}
	*burst = time.Now()
	var wg sync.WaitGroup
	const workers = 4
	for start := range min(workers, len(batch)) {
		wg.Go(func() {
			for i := start; i < len(batch) && ctx.Err() == nil; i += workers {
				if out[i] != nil {
					continue
				}
				item := batch[i]
				d, err := s.host.Item(ctx, item.ID)
				if err != nil || d == nil {
					cancel(errors.New("读取单集详情失败，请在宿主扫库完成后重试"))
					return
				}
				if d.ID != item.ID || d.LibraryID != item.LibraryID || d.Type != item.Type {
					cancel(errNativeScope)
					return
				}
				out[i] = d
				if save[i] != nil {
					save[i](d)
				}
			}
		})
	}
	wg.Wait()
	return out, context.Cause(ctx)
}

// Verify a candidate against the live host before preview, submission and
// execution. For a missing episode, the series must already be present.
func (s sdkCatalog) checkTitle(ctx context.Context, ids []string, id string, present bool) error {
	r, err := s.matchTitle(ctx, ids, id)
	if err != nil {
		return err
	}
	switch r.Status {
	case "unmatched":
		if !present {
			return nil
		}
	case "matched":
		if present && strings.HasPrefix(id, "tv/") {
			return nil
		}
	default:
		return errMatchConflict
	}
	return errors.New("本机片库已变化，请刷新片单后重新核对")
}

func (s sdkCatalog) matchTitle(ctx context.Context, ids []string, id string) (sdk.ExternalMatchResult, error) {
	if len(ids) == 0 || !validID.MatchString(id) {
		return sdk.ExternalMatchResult{}, errNativeScope
	}
	kind, tmdb, _ := strings.Cut(id, "/")
	typ := "Movie"
	if kind == "tv" {
		typ = "Series"
	}
	q := sdk.ExternalMatchQuery{Key: id, Type: typ, TMDB: tmdb, LibraryIDs: ids}
	out, err := s.host.MatchExternalItems(ctx, []sdk.ExternalMatchQuery{q})
	if err != nil || out == nil || len(out.Results) != 1 || out.Results[0].Key != id {
		return sdk.ExternalMatchResult{}, errors.New("无法通过宿主核对本机片库，已停止接收")
	}
	r := out.Results[0]
	if r.Status == "matched" && r.Match != nil && (!slices.Contains(ids, r.Match.LibraryID) || r.Match.Type != typ) {
		return sdk.ExternalMatchResult{}, errNativeScope
	}
	return r, nil
}
