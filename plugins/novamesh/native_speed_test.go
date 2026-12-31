package main

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

type pacedCatalog struct {
	*testCatalog
	active, peak atomic.Int32
	bad          string
}

func (s *pacedCatalog) ListMediaCatalog(_ context.Context, r sdk.CatalogListRequest) (*sdk.CatalogListResponse, error) {
	page := &sdk.CatalogListResponse{}
	for i := 0; i < 200; i++ {
		page.Items = append(page.Items, sdk.CatalogItem{ID: fmt.Sprint(i + 1), LibraryID: "7", Type: "Episode"})
	}
	return page, nil
}
func (s *pacedCatalog) Item(ctx context.Context, id string) (*sdk.Item, error) {
	n := s.active.Add(1)
	defer s.active.Add(-1)
	for old := s.peak.Load(); old < n && !s.peak.CompareAndSwap(old, n); old = s.peak.Load() {
	}
	select {
	case <-time.After(time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	item := &sdk.Item{ID: id, LibraryID: "7", Type: "Episode", SeriesID: "show", Path: "/video/" + id, SeasonNumber: new(1), EpisodeNumber: new(2)}
	if id == s.bad {
		item.LibraryID = "8"
	}
	return item, nil
}
func BenchmarkNativeEpisodes(b *testing.B) {
	s := &pacedCatalog{}
	scan := sdkCatalog{s}.reader([]string{"7"}, nil)
	for b.Loop() {
		if err := scan(b.Context(), "Episode", nil, func(catalogItem) {}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestConcurrentEpisodeScan(t *testing.T) {
	s := &pacedCatalog{}
	scan := sdkCatalog{s}.reader([]string{"7"}, nil)
	count := 0
	if err := scan(t.Context(), "Episode", nil, func(x catalogItem) {
		count++
		if x.ID != fmt.Sprint(count) || x.Path != "/video/"+x.ID || x.SeriesID != "show" {
			t.Fatal("unordered result", x)
		}
	}); err != nil || count != 200 || s.peak.Load() > 4 || s.peak.Load() < 2 || s.active.Load() != 0 {
		t.Fatal(count, s.peak.Load(), err)
	}
	s.bad = "12"
	if err := scan(t.Context(), "Episode", nil, func(catalogItem) { t.Fatal("published partial invalid batch") }); err != errNativeScope || s.active.Load() != 0 {
		t.Fatal("scope error or outstanding worker", err)
	}
}
func TestCatalogIDs(t *testing.T) {
	s := catalogIDs{blocks: map[uint64]uint64{}, other: map[string]bool{}}
	for _, id := range []string{"0", "1", "01", "63", "64", "65", "128", "18446744073709551615", "18446744073709551616", "a-b"} {
		if !s.add(id) || s.add(id) {
			t.Fatal(id)
		}
	}
}
