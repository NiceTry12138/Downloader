package engine

import (
	"bufio"
	"context"
	"net/http"
	"strings"
	"sync"
	"time"
)

// DefaultPublicTrackers provides curated high-availability public trackers
// used to boost peer discovery for magnet links (similar to AttachMagnetTracker2Torrent).
var DefaultPublicTrackers = []string{
	"udp://tracker.opentrackr.org:1337/announce",
	"udp://open.stealth.si:80/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://tracker.bittor.pw:1337/announce",
	"udp://public.popcorn-tracker.org:6969/announce",
	"udp://tracker.dler.org:6969/announce",
	"udp://exodus.desync.com:6969/announce",
	"udp://open.demonii.com:1337/announce",
	"udp://tracker.moeking.me:6969/announce",
	"udp://explodie.org:6969/announce",
	"udp://tracker1.bt.moestack.com:80/announce",
	"udp://tracker.tiny-vps.com:6969/announce",
	"https://tracker.tamersunion.org:443/announce",
	"https://tracker.gbitt.info:443/announce",
	"http://tracker.openbittorrent.com:80/announce",
}

var trackerListSources = []string{
	"https://cf.trackerslist.com/all.txt",
	"https://cf.trackerslist.com/best.txt",
	"https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_all.txt",
	"https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best.txt",
}

type TrackerPool struct {
	mu       sync.RWMutex
	trackers []string
	updated  time.Time
}

func NewTrackerPool() *TrackerPool {
	cp := make([]string, len(DefaultPublicTrackers))
	copy(cp, DefaultPublicTrackers)
	return &TrackerPool{trackers: cp}
}

func (p *TrackerPool) Tiers() [][]string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	tiers := make([][]string, 0, len(p.trackers))
	for _, tr := range p.trackers {
		tiers = append(tiers, []string{tr})
	}
	return tiers
}

func (p *TrackerPool) List() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := make([]string, len(p.trackers))
	copy(cp, p.trackers)
	return cp
}

// RefreshAsync fetches fresh public trackers in the background without blocking startup.
func (p *TrackerPool) RefreshAsync(ctx context.Context, onUpdated func(tiers [][]string)) {
	go func() {
		client := &http.Client{Timeout: 6 * time.Second}
		for _, src := range trackerListSources {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
			if err != nil {
				continue
			}
			req.Header.Set("User-Agent", "Downloader/1.0")
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			var fetched []string
			seen := make(map[string]struct{})
			scanner := bufio.NewScanner(resp.Body)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				if strings.HasPrefix(line, "udp://") || strings.HasPrefix(line, "http://") || strings.HasPrefix(line, "https://") {
					if _, ok := seen[line]; !ok {
						seen[line] = struct{}{}
						fetched = append(fetched, line)
					}
				}
			}
			_ = resp.Body.Close()
			if len(fetched) >= 5 {
				// Merge with built-in defaults (capped at 40 trackers).
				for _, def := range DefaultPublicTrackers {
					if _, ok := seen[def]; !ok {
						seen[def] = struct{}{}
						fetched = append(fetched, def)
					}
				}
				if len(fetched) > 80 {
					fetched = fetched[:80]
				}
				p.mu.Lock()
				p.trackers = fetched
				p.updated = time.Now()
				p.mu.Unlock()
				if onUpdated != nil {
					onUpdated(p.Tiers())
				}
				return
			}
		}
	}()
}
