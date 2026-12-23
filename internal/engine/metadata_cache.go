package engine

import (
	"bytes"
	"context"
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// MetadataCache implements a local persistent .torrent cache plus fast public cache lookup
// (analogous to Xunlei's cloud BT metadata pool) so magnet links resolve metadata in <1s when cached.
type MetadataCache struct {
	dir        string
	httpClient *http.Client
}

func NewMetadataCache(baseDir string) (*MetadataCache, error) {
	dir := filepath.Join(baseDir, "metadata_cache")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &MetadataCache{
		dir: dir,
		httpClient: &http.Client{
			Timeout: 4 * time.Second,
		},
	}, nil
}

// ParseMagnetInfoHash extracts a lowercase 40-char hex infohash and any tracker URLs from a magnet URI.
func ParseMagnetInfoHash(magnetURI string) (infoHashHex string, trackers []string, displayName string, err error) {
	u, err := url.Parse(strings.TrimSpace(magnetURI))
	if err != nil || !strings.EqualFold(u.Scheme, "magnet") {
		return "", nil, "", fmt.Errorf("invalid magnet URI")
	}
	q := u.Query()
	displayName = q.Get("dn")
	trackers = q["tr"]
	for _, xt := range q["xt"] {
		lower := strings.ToLower(xt)
		if strings.HasPrefix(lower, "urn:btih:") {
			raw := strings.TrimPrefix(lower, "urn:btih:")
			if len(raw) == 40 {
				if _, decErr := hex.DecodeString(raw); decErr == nil {
					infoHashHex = raw
					break
				}
			} else if len(raw) == 32 {
				b, decErr := base32.StdEncoding.DecodeString(strings.ToUpper(raw))
				if decErr == nil && len(b) == 20 {
					infoHashHex = hex.EncodeToString(b)
					break
				}
			}
		}
	}
	if infoHashHex == "" {
		return "", nil, "", fmt.Errorf("missing valid btih infohash in magnet URI")
	}
	return infoHashHex, trackers, displayName, nil
}

func (c *MetadataCache) cachePath(infoHashHex string) string {
	return filepath.Join(c.dir, strings.ToLower(infoHashHex)+".torrent")
}

// LoadLocal tries to load a previously cached .torrent from local disk.
func (c *MetadataCache) LoadLocal(infoHashHex string) (*metainfo.MetaInfo, error) {
	p := c.cachePath(infoHashHex)
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	mi, err := metainfo.Load(f)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(mi.HashInfoBytes().HexString(), infoHashHex) {
		return nil, fmt.Errorf("cached torrent infohash mismatch")
	}
	return mi, nil
}

// SaveLocal persists a valid MetaInfo to the local metadata cache.
func (c *MetadataCache) SaveLocal(infoHashHex string, mi *metainfo.MetaInfo) error {
	if mi == nil || infoHashHex == "" {
		return nil
	}
	p := c.cachePath(infoHashHex)
	tmp := p + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := mi.Write(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, p)
}

// LookupPublicCache queries public .torrent metadata caches concurrently (first valid
// SHA-1-verified response wins), caching locally on hit. Falls back cleanly on miss.
func (c *MetadataCache) LookupPublicCache(ctx context.Context, infoHashHex string) (*metainfo.MetaInfo, string, error) {
	if mi, err := c.LoadLocal(infoHashHex); err == nil {
		return mi, "local-cache", nil
	}
	upper := strings.ToUpper(infoHashHex)
	mirrors := []string{
		fmt.Sprintf("https://itorrents.org/torrent/%s.torrent", upper),
		fmt.Sprintf("https://torrage.info/torrent.php?h=%s", upper),
	}

	raceCtx, cancelAll := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancelAll()

	type result struct {
		mi *metainfo.MetaInfo
	}
	resCh := make(chan result, len(mirrors))

	for _, endpoint := range mirrors {
		go func(ep string) {
			req, err := http.NewRequestWithContext(raceCtx, http.MethodGet, ep, nil)
			if err != nil {
				resCh <- result{}
				return
			}
			req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
			resp, err := c.httpClient.Do(req)
			if err != nil {
				resCh <- result{}
				return
			}
			data, readErr := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
			_ = resp.Body.Close()
			if readErr != nil || resp.StatusCode != http.StatusOK || len(data) < 64 {
				resCh <- result{}
				return
			}
			mi, err := metainfo.Load(bytes.NewReader(data))
			if err != nil || !strings.EqualFold(mi.HashInfoBytes().HexString(), infoHashHex) {
				resCh <- result{}
				return
			}
			resCh <- result{mi: mi}
		}(endpoint)
	}

	for range mirrors {
		select {
		case r := <-resCh:
			if r.mi != nil {
				cancelAll()
				_ = c.SaveLocal(infoHashHex, r.mi)
				return r.mi, "public-cache", nil
			}
		case <-raceCtx.Done():
			return nil, "", fmt.Errorf("metadata lookup timed out")
		}
	}
	return nil, "", fmt.Errorf("metadata not found in cache")
}
