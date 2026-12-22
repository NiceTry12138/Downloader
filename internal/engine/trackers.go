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
// including raw-IP (IPv4 + IPv6) and HTTP/HTTPS/UDP trackers so peer discovery
// works even in restricted DNS or NAT environments.
var DefaultPublicTrackers = []string{
	// Raw IP trackers (immune to DNS / Fake-IP issues)
	"udp://93.158.213.92:1337/announce",
	"udp://52.58.128.163:6969/announce",
	"http://207.241.226.111:6969/announce",
	"http://207.241.231.226:6969/announce",
	"udp://[2a03:7220:8083:cd00::1]:451/announce",
	"udp://[2a04:ac00:1:3dd8::1:2710]:2710/announce",
	// High-availability global UDP & HTTP/HTTPS trackers
	"udp://tracker.opentrackr.org:1337/announce",
	"http://tracker.opentrackr.org:1337/announce",
	"udp://open.stealth.si:80/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://open.demonii.com:1337/announce",
	"udp://tracker.dler.org:6969/announce",
	"http://tracker.dler.org:6969/announce",
	"udp://exodus.desync.com:6969/announce",
	"udp://explodie.org:6969/announce",
	"udp://tracker.moeking.me:6969/announce",
	"udp://tracker1.bt.moestack.com:80/announce",
	"udp://tracker.tiny-vps.com:6969/announce",
	"udp://tracker.bittor.pw:1337/announce",
	"udp://admin.52ywp.com:6969/announce",
	"https://tracker.tamersunion.org:443/announce",
	"https://tracker.gbitt.info:443/announce",
	"https://tracker.zhuqiy.com:443/announce",
	"http://tracker.mywaifu.best:6969/announce",
	"http://nyaa.tracker.wf:7777/announce",
	"http://tracker.openbittorrent.com:80/announce",
}

// Fetch both domain-based and raw-IP tracker lists (IPv4 + IPv6) and merge them.
var trackerListGroups = [][]string{
	{
		"https://cf.trackerslist.com/all.txt",
		"https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_all.txt",
	},
	{
		"https://cf.trackerslist.com/all_ip.txt",
		"https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_all_ip.txt",
	},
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

// RefreshAsync fetches fresh domain + raw-IP public trackers in the background.
func (p *TrackerPool) RefreshAsync(ctx context.Context, onUpdated func(tiers [][]string)) {
	go func() {
		client := &http.Client{Timeout: 6 * time.Second}
		seen := make(map[string]struct{})
		var merged []string

		// Seed with built-in defaults (raw IP + top trackers first)
		for _, def := range DefaultPublicTrackers {
			seen[def] = struct{}{}
			merged = append(merged, def)
		}

		fetchedAny := false
		for _, group := range trackerListGroups {
			for _, src := range group {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
				if err != nil {
					continue
				}
				req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
				resp, err := client.Do(req)
				if err != nil {
					continue
				}
				added := 0
				scanner := bufio.NewScanner(resp.Body)
				for scanner.Scan() {
					line := strings.TrimSpace(scanner.Text())
					if line == "" || strings.HasPrefix(line, "#") {
						continue
					}
					if strings.HasPrefix(line, "udp://") || strings.HasPrefix(line, "http://") || strings.HasPrefix(line, "https://") {
						if _, ok := seen[line]; !ok {
							seen[line] = struct{}{}
							merged = append(merged, line)
							added++
						}
					}
				}
				_ = resp.Body.Close()
				if added >= 5 {
					fetchedAny = true
					break
				}
			}
		}

		if fetchedAny {
			if len(merged) > 120 {
				merged = merged[:120]
			}
			p.mu.Lock()
			p.trackers = merged
			p.updated = time.Now()
			p.mu.Unlock()
			if onUpdated != nil {
				onUpdated(p.Tiers())
			}
		}
	}()
}
