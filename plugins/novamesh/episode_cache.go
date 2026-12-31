package main

import (
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"

	"github.com/Mzxya/novaemby-plugins/sdk"
)

// The SDK has no revision for episode details. Reuse only for opt-in
// scheduled inventory, never for file grants. Manual scans always re-read.
type episodeMemo struct {
	mu    sync.Mutex
	epoch uint64
	rows  map[string]episodeDetail
}
type episodeDetail struct {
	digest               [32]byte
	series, path         string
	season, episode, end int
	expires              time.Time
}
type episodePass struct {
	memo  *episodeMemo
	reuse bool
}

func (m *episodeMemo) invalidate(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch++
	if id == "" {
		m.rows = nil
	} else {
		delete(m.rows, id)
	}
}
func (p episodePass) details(ctxItem sdk.CatalogItem) (*sdk.Item, func(*sdk.Item)) {
	if p.memo == nil {
		return nil, nil
	}
	b, err := json.Marshal(ctxItem)
	if err != nil {
		return nil, nil
	}
	digest := sha256.Sum256(b)
	m := p.memo
	m.mu.Lock()
	row, ok := m.rows[ctxItem.ID]
	epoch := m.epoch
	m.mu.Unlock()
	if p.reuse && ok && row.digest == digest && time.Now().Before(row.expires) {
		return &sdk.Item{ID: ctxItem.ID, LibraryID: ctxItem.LibraryID, Type: "Episode", SeriesID: row.series, Path: row.path, SeasonNumber: &row.season, EpisodeNumber: &row.episode, EpisodeNumberEnd: &row.end}, nil
	}
	return nil, func(item *sdk.Item) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if epoch != m.epoch {
			return
		}
		delete(m.rows, ctxItem.ID)
		if item.SeasonNumber == nil || item.EpisodeNumber == nil || item.SeriesID == "" || len(m.rows) >= 100000 {
			return
		}
		if m.rows == nil {
			m.rows = map[string]episodeDetail{}
		}
		detail := episodeDetail{digest: digest, series: item.SeriesID, season: *item.SeasonNumber, episode: *item.EpisodeNumber, expires: time.Now().Add(6 * time.Hour)}
		if item.EpisodeNumberEnd != nil {
			detail.end = *item.EpisodeNumberEnd
		}
		if item.Path != ctxItem.Path {
			detail.path = item.Path
		}
		m.rows[item.ID] = detail
	}
}
