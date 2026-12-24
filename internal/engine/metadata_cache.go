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
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// MetadataProvider abstracts a remote source of BitTorrent .torrent metadata.
type MetadataProvider interface {
	Name() string
	Lookup(ctx context.Context, infoHashHex string) (*metainfo.MetaInfo, error)
}

// HTTPMirrorMetadataProvider fetches .torrent files from a public HTTP mirror template.
type HTTPMirrorMetadataProvider struct {
	name        string
	urlTemplate string
	client      *http.Client
	timeout     time.Duration
}

func NewHTTPMirrorMetadataProvider(name, urlTemplate string, timeout time.Duration) *HTTPMirrorMetadataProvider {
	if timeout <= 0 {
		timeout = 3500 * time.Millisecond
	}
	return &HTTPMirrorMetadataProvider{
		name:        name,
		urlTemplate: urlTemplate,
		client:      &http.Client{Timeout: timeout + 500*time.Millisecond},
		timeout:     timeout,
	}
}

func (p *HTTPMirrorMetadataProvider) Name() string {
	return p.name
}

func (p *HTTPMirrorMetadataProvider) Lookup(ctx context.Context, infoHashHex string) (*metainfo.MetaInfo, error) {
	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	endpoint := fmt.Sprintf(p.urlTemplate, strings.ToUpper(infoHashHex))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode != http.StatusOK || len(data) < 64 {
		return nil, fmt.Errorf("mirror HTTP %d (len=%d)", resp.StatusCode, len(data))
	}
	mi, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(mi.HashInfoBytes().HexString(), infoHashHex) {
		return nil, fmt.Errorf("infohash mismatch")
	}
	return mi, nil
}

// MetadataCache implements a local persistent .torrent cache plus parallel remote MetadataProviders
// so magnet links resolve metadata in <1s when cached without blocking DHT.
type MetadataCache struct {
	dir             string
	mu              sync.RWMutex
	providers       []MetadataProvider
	providerTimeout time.Duration
}

func NewMetadataCache(baseDir string) (*MetadataCache, error) {
	dir := filepath.Join(baseDir, "metadata_cache")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	timeout := 3500 * time.Millisecond
	return &MetadataCache{
		dir:             dir,
		providerTimeout: timeout,
		providers: []MetadataProvider{
			NewHTTPMirrorMetadataProvider("public-mirror", "https://itorrents.org/torrent/%s.torrent", timeout),
			NewHTTPMirrorMetadataProvider("public-mirror", "https://torrage.info/torrent.php?h=%s", timeout),
		},
	}, nil
}

// AddProvider registers an additional remote MetadataProvider (e.g. self-hosted Registry).
func (c *MetadataCache) AddProvider(p MetadataProvider) {
	if p == nil {
		return
	}
	c.mu.Lock()
	c.providers = append(c.providers, p)
	c.mu.Unlock()
}

// SetNamedProvider replaces any existing provider with the same Name() and prepends p,
// or removes it if p is nil.
func (c *MetadataCache) SetNamedProvider(name string, p MetadataProvider) {
	c.mu.Lock()
	filtered := make([]MetadataProvider, 0, len(c.providers)+1)
	if p != nil {
		filtered = append(filtered, p)
	}
	for _, existing := range c.providers {
		if existing != nil && existing.Name() != name {
			filtered = append(filtered, existing)
		}
	}
	c.providers = filtered
	c.mu.Unlock()
}

// SetProviders replaces the registered remote MetadataProviders (primarily for testing/custom setups).
func (c *MetadataCache) SetProviders(providers []MetadataProvider, timeout time.Duration) {
	c.mu.Lock()
	c.providers = append([]MetadataProvider(nil), providers...)
	if timeout > 0 {
		c.providerTimeout = timeout
	}
	c.mu.Unlock()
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

// LookupRemote queries all registered remote MetadataProviders concurrently with independent
// per-provider timeouts. The first SHA-1-verified response wins and cancels all other lookups.
func (c *MetadataCache) LookupRemote(ctx context.Context, infoHashHex string) (*metainfo.MetaInfo, string, error) {
	c.mu.RLock()
	providers := append([]MetadataProvider(nil), c.providers...)
	timeout := c.providerTimeout
	c.mu.RUnlock()

	if len(providers) == 0 {
		return nil, "", fmt.Errorf("no remote metadata providers configured")
	}
	if timeout <= 0 {
		timeout = 3500 * time.Millisecond
	}

	raceCtx, cancelAll := context.WithTimeout(ctx, timeout)
	defer cancelAll()

	type result struct {
		mi     *metainfo.MetaInfo
		source string
	}
	resCh := make(chan result, len(providers))

	for _, prov := range providers {
		go func(p MetadataProvider) {
			pCtx, pCancel := context.WithTimeout(raceCtx, timeout)
			defer pCancel()

			mi, err := p.Lookup(pCtx, infoHashHex)
			if err != nil || mi == nil {
				resCh <- result{}
				return
			}
			// Always enforce SHA-1 infohash verification centrally regardless of provider implementation.
			if !strings.EqualFold(mi.HashInfoBytes().HexString(), infoHashHex) {
				resCh <- result{}
				return
			}
			resCh <- result{mi: mi, source: p.Name()}
		}(prov)
	}

	for range providers {
		select {
		case r := <-resCh:
			if r.mi != nil {
				cancelAll()
				_ = c.SaveLocal(infoHashHex, r.mi)
				return r.mi, r.source, nil
			}
		case <-raceCtx.Done():
			return nil, "", fmt.Errorf("metadata lookup timed out")
		}
	}
	return nil, "", fmt.Errorf("metadata not found in remote providers")
}

// LookupPublicCache checks local disk cache first, then races all registered remote providers.
func (c *MetadataCache) LookupPublicCache(ctx context.Context, infoHashHex string) (*metainfo.MetaInfo, string, error) {
	if mi, err := c.LoadLocal(infoHashHex); err == nil {
		return mi, "local-cache", nil
	}
	return c.LookupRemote(ctx, infoHashHex)
}
