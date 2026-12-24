package engine

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/NiceTry12138/Downloader/internal/accel"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/time/rate"
)

type FileSnapshot struct {
	Index          int     `json:"index"`
	Path           string  `json:"path"`
	Length         int64   `json:"length"`
	CompletedBytes int64   `json:"completedBytes"`
	Progress       float64 `json:"progress"`
	Selected       bool    `json:"selected"`
	Playable       bool    `json:"playable"`
	BrowserNative  bool    `json:"browserNative"`
}

type DynamicSource struct {
	Kind      string `json:"kind"` // webseed, tracker, edge, http-mirror
	URL       string `json:"url"`
	Provider  string `json:"provider"` // manual, magnet, tracker-pool, registry, feed
	AddedAt   int64  `json:"addedAt"`
	ExpiresAt int64  `json:"expiresAt,omitempty"` // 0 = no expiry
}

type TaskSnapshot struct {
	ID               string          `json:"id"`
	Kind             string          `json:"kind"` // magnet, torrent, http
	Name             string          `json:"name"`
	Status           string          `json:"status"` // resolving, downloading, seeding, paused, completed, error, missing
	Error            string          `json:"error,omitempty"`
	MetadataSource   string          `json:"metadataSource,omitempty"`
	SavePath         string          `json:"savePath"`
	TotalBytes       int64           `json:"totalBytes"`
	CompletedBytes   int64           `json:"completedBytes"`
	Progress         float64         `json:"progress"`
	DownloadSpeed    int64           `json:"downloadSpeed"`
	UploadSpeed      int64           `json:"uploadSpeed"`
	ETASeconds       int64           `json:"etaSeconds"`
	ActivePeers      int             `json:"activePeers"`
	TotalPeers       int             `json:"totalPeers"`
	ConnectedSeeders int             `json:"connectedSeeders"`
	TrackerCount     int             `json:"trackerCount"`
	WebSeeds         []string        `json:"webSeeds,omitempty"`
	Sources          []DynamicSource `json:"sources,omitempty"`
	CreatedAt        int64           `json:"createdAt"`
	Files            []FileSnapshot  `json:"files,omitempty"`
}

type GlobalStats struct {
	DownloadSpeed int64  `json:"downloadSpeed"`
	UploadSpeed   int64  `json:"uploadSpeed"`
	ActiveCount   int    `json:"activeCount"`
	TotalCount    int    `json:"totalCount"`
	TrackerCount  int    `json:"trackerCount"`
	DHTNodes      int    `json:"dhtNodes"`
	ListenPort    int    `json:"listenPort"`
	HasIPv6       bool   `json:"hasIPv6"`
	DownloadDir   string `json:"downloadDir"`
	ProxyURL      string `json:"proxyUrl"`
	RelayURL      string `json:"relayUrl"`
}

type Settings struct {
	ProxyURL             string `json:"proxyUrl"`
	DownloadDir          string `json:"downloadDir"`
	ListenPort           int    `json:"listenPort"`
	RelayURL             string `json:"relayUrl"`
	RelayToken           string `json:"relayToken"`
	AccelEnabled         bool   `json:"accelEnabled,omitempty"`
	AccelURL             string `json:"accelUrl,omitempty"`
	AccelToken           string `json:"accelToken,omitempty"`
	AccelPublishMetadata bool   `json:"accelPublishMetadata,omitempty"`
	AccelPublishContent  bool   `json:"accelPublishContent,omitempty"`
	AccelFeedEnabled     bool   `json:"accelFeedEnabled,omitempty"`
	AccelFeedPubKey      string `json:"accelFeedPubKey,omitempty"`
}

type SettingsUpdateResult struct {
	Settings
	RequiresRestart bool     `json:"requiresRestart"`
	RestartFields   []string `json:"restartFields,omitempty"`
}

type persistedTask struct {
	ID            string       `json:"id"`
	Kind          string       `json:"kind"`
	URI           string       `json:"uri"`
	WebSeeds      []string     `json:"webSeeds,omitempty"`
	Paused        bool         `json:"paused,omitempty"`
	SelectedFiles map[int]bool `json:"selectedFiles,omitempty"`
	// HTTP task fields
	Name      string `json:"name,omitempty"`
	SavePath  string `json:"savePath,omitempty"`
	TotalSize int64  `json:"totalSize,omitempty"`
	Status    string `json:"status,omitempty"`
	Error     string `json:"error,omitempty"`
}

type btTaskEntry struct {
	id             string
	kind           string
	uri            string
	displayName    string
	metadataSource string
	torrent        *torrent.Torrent
	webSeeds       []string
	webSeedSet     map[string]struct{}
	trackerSet     map[string]struct{}
	sources        []DynamicSource
	trackerCount   int
	lastFeedSeq    uint64
	paused         bool
	createdAt      time.Time

	lastReadBytes  int64
	lastWriteBytes int64
	downWindow     [3]int64
	upWindow       [3]int64
	winIdx         int
	downSpeed      int64
	upSpeed        int64
	selectedFiles  map[int]bool
}

type Engine struct {
	mu                sync.RWMutex
	client            *torrent.Client
	metaCache         *MetadataCache
	trackerPool       *TrackerPool
	accelMetaStore    *accel.MetadataStore
	accelContentStore *accel.ContentStore
	accelFeedAuth     *accel.FeedAuthority
	accelEdgePool     *accel.EdgePool
	accelClient       *accel.Client
	downloadDir       string
	activeDownloadDir string
	stateDir          string
	proxyURL          string
	relayURL          string
	relayToken        string
	accelEnabled      bool
	accelURL          string
	accelToken        string
	accelPublishMeta  bool
	accelPublishCont  bool
	accelFeedEnabled  bool
	accelFeedPubKey   string
	listenPort        int
	activeListenPort  int
	maxUploadKB       int
	hasIPv6           bool

	btTasks         map[string]*btTaskEntry
	httpTasks       map[string]*HTTPTask
	httpPrev        map[string]int64
	indexedTasks    map[string]bool
	indexingTasks   map[string]bool
	indexRetryAfter map[string]time.Time
	hashSem         chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
}

func NewEngine(downloadDir, stateDir string, maxUploadKB int) (*Engine, error) {
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		return nil, fmt.Errorf("create download dir: %w", err)
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("create state dir: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		trackerPool:     NewTrackerPool(),
		downloadDir:     downloadDir,
		stateDir:        stateDir,
		listenPort:      51413,
		maxUploadKB:     maxUploadKB,
		hasIPv6:         HasGlobalIPv6(),
		btTasks:         make(map[string]*btTaskEntry),
		httpTasks:       make(map[string]*HTTPTask),
		httpPrev:        make(map[string]int64),
		indexedTasks:    make(map[string]bool),
		indexingTasks:   make(map[string]bool),
		indexRetryAfter: make(map[string]time.Time),
		hashSem:         make(chan struct{}, 1),
		ctx:             ctx,
		cancel:          cancel,
	}
	e.loadSettings()
	if err := os.MkdirAll(e.downloadDir, 0o755); err != nil {
		cancel()
		return nil, fmt.Errorf("create configured download dir: %w", err)
	}
	e.activeDownloadDir = e.downloadDir

	metaCache, err := NewMetadataCache(stateDir)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init metadata cache: %w", err)
	}
	e.metaCache = metaCache

	accelMetaStore, err := accel.NewMetadataStore(stateDir)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init accel metadata store: %w", err)
	}
	e.accelMetaStore = accelMetaStore

	accelContentStore, err := accel.NewContentStore(stateDir)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init accel content store: %w", err)
	}
	e.accelContentStore = accelContentStore

	accelFeedAuth, err := accel.NewFeedAuthority(stateDir)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init accel feed authority: %w", err)
	}
	e.accelFeedAuth = accelFeedAuth
	e.accelEdgePool = accel.NewEdgePool(stateDir)
	e.accelEdgePool.StartHealthLoop(ctx, 30*time.Second, 5*time.Minute)
	e.syncAccelClientLocked()

	buildCfg := func(port int) *torrent.ClientConfig {
		cfg := torrent.NewDefaultClientConfig()
		cfg.DataDir = e.downloadDir
		cfg.ListenPort = port
		cfg.NoDHT = false
		cfg.Seed = true
		cfg.AcceptPeerConnections = true
		cfg.NoDefaultPortForwarding = false
		cfg.EstablishedConnsPerTorrent = 200
		cfg.HalfOpenConnsPerTorrent = 80
		cfg.TotalHalfOpenConns = 400
		cfg.TorrentPeersHighWater = 1000
		cfg.TorrentPeersLowWater = 200
		cfg.NominalDialTimeout = 8 * time.Second
		cfg.MinDialTimeout = 3 * time.Second
		cfg.HandshakesTimeout = 10 * time.Second
		if e.maxUploadKB > 0 {
			limitBytes := e.maxUploadKB * 1024
			burst := limitBytes * 2
			if burst < 64*1024 {
				burst = 64 * 1024
			}
			cfg.UploadRateLimiter = rate.NewLimiter(rate.Limit(limitBytes), burst)
		}
		cfg.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{
			Preferred:        true,
			RequirePreferred: false,
		}
		cfg.HTTPProxy = e.proxyFunc
		cfg.HTTPUserAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Downloader/1.0"
		return cfg
	}

	// Prefer fixed listen port (51413 by default) so router port-forwarding & UPnP stay stable;
	// automatically fall back to ephemeral port 0 if occupied.
	client, err := torrent.NewClient(buildCfg(e.listenPort))
	if err != nil && e.listenPort != 0 {
		client, err = torrent.NewClient(buildCfg(0))
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init torrent client: %w", err)
	}
	e.client = client
	e.activeListenPort = e.listenPort

	e.logEvent("ENGINE_START listenPort=%d configuredPort=%d maxUploadKB=%d hasIPv6=%v proxy=%q downloadDir=%q",
		client.LocalPort(), e.listenPort, e.maxUploadKB, e.hasIPv6, e.proxyURL, e.downloadDir)
	if addrs, dnsErr := net.LookupHost("tracker.opentrackr.org"); dnsErr == nil {
		e.logEvent("DNS_CHECK tracker.opentrackr.org -> %v", addrs)
	}

	e.trackerPool.RefreshAsync(ctx, func(tiers [][]string) {
		var urls []string
		for _, tier := range tiers {
			urls = append(urls, tier...)
		}
		e.mu.Lock()
		for _, entry := range e.btTasks {
			if entry.torrent != nil {
				e.addTrackersLocked(entry, urls, "tracker-pool", 0)
			}
		}
		e.mu.Unlock()
		e.logEvent("TRACKER_POOL_REFRESHED count=%d", len(urls))
	})
	e.restoreTasks()
	go e.speedSamplerLoop()
	go e.diagnosticLogLoop()

	return e, nil
}

func (e *Engine) logEvent(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	log.Printf("[Downloader] %s", msg)
	logPath := filepath.Join(e.stateDir, "engine.log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(f, "%s %s\n", time.Now().Format("2006-01-02 15:04:05"), msg)
	_ = f.Close()
}

func (e *Engine) diagnosticLogLoop() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			gs := e.GlobalStats()
			tasks := e.ListTasks()
			if len(tasks) == 0 {
				continue
			}
			for _, t := range tasks {
				if t.Status == "downloading" || t.Status == "resolving" {
					e.logEvent("TASK id=%s status=%s progress=%.2f%% comp=%d/%d down=%dB/s up=%dB/s activePeers=%d totalPeers=%d seeders=%d dhtNodes=%d trackers=%d",
						t.ID[:minInt(12, len(t.ID))], t.Status, t.Progress, t.CompletedBytes, t.TotalBytes,
						t.DownloadSpeed, t.UploadSpeed, t.ActivePeers, t.TotalPeers, t.ConnectedSeeders, gs.DHTNodes, t.TrackerCount)
				}
			}
		}
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (e *Engine) proxyFunc(req *http.Request) (*url.URL, error) {
	e.mu.RLock()
	p := strings.TrimSpace(e.proxyURL)
	e.mu.RUnlock()
	if p != "" {
		if !strings.Contains(p, "://") {
			p = "http://" + p
		}
		return url.Parse(p)
	}
	return http.ProxyFromEnvironment(req)
}

func (e *Engine) GetSettings() Settings {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return Settings{
		ProxyURL:             e.proxyURL,
		DownloadDir:          e.downloadDir,
		ListenPort:           e.listenPort,
		RelayURL:             e.relayURL,
		RelayToken:           e.relayToken,
		AccelEnabled:         e.accelEnabled,
		AccelURL:             e.accelURL,
		AccelToken:           e.accelToken,
		AccelPublishMetadata: e.accelPublishMeta,
		AccelPublishContent:  e.accelPublishCont,
		AccelFeedEnabled:     e.accelFeedEnabled,
		AccelFeedPubKey:      e.accelFeedPubKey,
	}
}

func (e *Engine) syncAccelClientLocked() {
	if e.accelEnabled && e.accelURL != "" {
		c := accel.NewClient(e.accelURL, e.accelToken, 3*time.Second)
		e.accelClient = c
		if e.metaCache != nil {
			e.metaCache.SetNamedProvider("registry", c)
		}
	} else {
		e.accelClient = nil
		if e.metaCache != nil {
			e.metaCache.SetNamedProvider("registry", nil)
		}
	}
}

func (e *Engine) AccelMetadataStore() *accel.MetadataStore {
	return e.accelMetaStore
}

func (e *Engine) AccelContentStore() *accel.ContentStore {
	return e.accelContentStore
}

func (e *Engine) AccelFeedAuthority() *accel.FeedAuthority {
	return e.accelFeedAuth
}

func (e *Engine) AccelEdgePool() *accel.EdgePool {
	return e.accelEdgePool
}

func (e *Engine) UpdateSettings(s Settings) (SettingsUpdateResult, error) {
	p := strings.TrimSpace(s.ProxyURL)
	if p != "" {
		check := p
		if !strings.Contains(check, "://") {
			check = "http://" + check
		}
		if _, err := url.Parse(check); err != nil {
			return SettingsUpdateResult{}, fmt.Errorf("invalid proxy URL: %w", err)
		}
		p = check
	}
	rURL := strings.TrimRight(strings.TrimSpace(s.RelayURL), "/")
	if rURL != "" {
		if !strings.Contains(rURL, "://") {
			rURL = "http://" + rURL
		}
		if _, err := url.Parse(rURL); err != nil {
			return SettingsUpdateResult{}, fmt.Errorf("invalid relay URL: %w", err)
		}
	}
	aURL := strings.TrimRight(strings.TrimSpace(s.AccelURL), "/")
	if aURL != "" {
		if !strings.Contains(aURL, "://") {
			aURL = "http://" + aURL
		}
		if _, err := url.Parse(aURL); err != nil {
			return SettingsUpdateResult{}, fmt.Errorf("invalid accel URL: %w", err)
		}
	}
	if s.ListenPort < 0 || s.ListenPort > 65535 {
		return SettingsUpdateResult{}, fmt.Errorf("invalid listenPort: %d", s.ListenPort)
	}
	newDir := strings.TrimSpace(s.DownloadDir)
	if newDir != "" {
		cleanedDir := filepath.Clean(newDir)
		if err := os.MkdirAll(cleanedDir, 0o755); err != nil {
			return SettingsUpdateResult{}, fmt.Errorf("invalid downloadDir: %w", err)
		}
		newDir = cleanedDir
	}

	e.mu.Lock()
	e.proxyURL = p
	e.relayURL = rURL
	e.relayToken = strings.TrimSpace(s.RelayToken)
	e.accelEnabled = s.AccelEnabled
	e.accelURL = aURL
	e.accelToken = strings.TrimSpace(s.AccelToken)
	e.accelPublishMeta = s.AccelPublishMetadata
	e.accelPublishCont = s.AccelPublishContent
	e.accelFeedEnabled = s.AccelFeedEnabled
	e.accelFeedPubKey = strings.TrimSpace(s.AccelFeedPubKey)
	e.syncAccelClientLocked()

	if s.ListenPort >= 0 {
		e.listenPort = s.ListenPort
	}
	if newDir != "" {
		e.downloadDir = newDir
	}
	if p != "" {
		_ = os.Setenv("HTTP_PROXY", p)
		_ = os.Setenv("HTTPS_PROXY", p)
	} else {
		_ = os.Unsetenv("HTTP_PROXY")
		_ = os.Unsetenv("HTTPS_PROXY")
	}

	var restartFields []string
	if e.listenPort != e.activeListenPort {
		restartFields = append(restartFields, "listenPort")
	}
	if e.activeDownloadDir != "" && e.downloadDir != e.activeDownloadDir {
		restartFields = append(restartFields, "downloadDir")
	}
	cur := Settings{
		ProxyURL:             e.proxyURL,
		DownloadDir:          e.downloadDir,
		ListenPort:           e.listenPort,
		RelayURL:             e.relayURL,
		RelayToken:           e.relayToken,
		AccelEnabled:         e.accelEnabled,
		AccelURL:             e.accelURL,
		AccelToken:           e.accelToken,
		AccelPublishMetadata: e.accelPublishMeta,
		AccelPublishContent:  e.accelPublishCont,
		AccelFeedEnabled:     e.accelFeedEnabled,
		AccelFeedPubKey:      e.accelFeedPubKey,
	}
	e.mu.Unlock()
	e.saveSettings()
	return SettingsUpdateResult{
		Settings:        cur,
		RequiresRestart: len(restartFields) > 0,
		RestartFields:   restartFields,
	}, nil
}

func (e *Engine) settingsFile() string {
	return filepath.Join(e.stateDir, "settings.json")
}

func (e *Engine) loadSettings() {
	data, err := os.ReadFile(e.settingsFile())
	if err != nil {
		return
	}
	var s Settings
	if err := json.Unmarshal(data, &s); err != nil {
		return
	}
	if strings.TrimSpace(s.ProxyURL) != "" {
		e.proxyURL = strings.TrimSpace(s.ProxyURL)
		_ = os.Setenv("HTTP_PROXY", e.proxyURL)
		_ = os.Setenv("HTTPS_PROXY", e.proxyURL)
	}
	if s.ListenPort > 0 && s.ListenPort <= 65535 {
		e.listenPort = s.ListenPort
	}
	if strings.TrimSpace(s.DownloadDir) != "" {
		e.downloadDir = filepath.Clean(strings.TrimSpace(s.DownloadDir))
	}
	e.relayURL = strings.TrimRight(strings.TrimSpace(s.RelayURL), "/")
	e.relayToken = strings.TrimSpace(s.RelayToken)
	e.accelEnabled = s.AccelEnabled
	e.accelURL = strings.TrimRight(strings.TrimSpace(s.AccelURL), "/")
	e.accelToken = strings.TrimSpace(s.AccelToken)
	e.accelPublishMeta = s.AccelPublishMetadata
	e.accelPublishCont = s.AccelPublishContent
	e.accelFeedEnabled = s.AccelFeedEnabled
	e.accelFeedPubKey = strings.TrimSpace(s.AccelFeedPubKey)
}

// HasGlobalIPv6 checks whether this host has a globally routable unicast IPv6 address.
func HasGlobalIPv6() bool {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil || ip.To4() != nil {
			continue
		}
		if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsPrivate() {
			continue
		}
		if ip.IsGlobalUnicast() {
			return true
		}
	}
	return false
}

func (e *Engine) saveSettings() {
	s := e.GetSettings()
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(e.settingsFile(), data, 0o644)
}

func (e *Engine) Close() {
	e.cancel()
	e.mu.Lock()
	hts := make([]*HTTPTask, 0, len(e.httpTasks))
	for _, ht := range e.httpTasks {
		hts = append(hts, ht)
	}
	e.mu.Unlock()
	for _, ht := range hts {
		ht.Pause()
	}
	e.saveTasks()
	if e.client != nil {
		e.client.Close()
	}
}

func (e *Engine) runtimeDownloadDirLocked() string {
	if e.activeDownloadDir != "" {
		return e.activeDownloadDir
	}
	return e.downloadDir
}

func (e *Engine) DownloadDir() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.runtimeDownloadDirLocked()
}

func (e *Engine) AddMetadataProvider(p MetadataProvider) {
	if e.metaCache != nil {
		e.metaCache.AddProvider(p)
	}
}

func (e *Engine) speedSamplerLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			e.sampleSpeeds()
		}
	}
}

func (e *Engine) sampleSpeeds() {
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, entry := range e.btTasks {
		if entry.torrent == nil {
			continue
		}
		st := entry.torrent.Stats()
		curRead := st.BytesReadData.Int64()
		curWrite := st.BytesWrittenData.Int64()
		var dRead, dWrite int64
		if entry.lastReadBytes > 0 && curRead >= entry.lastReadBytes {
			dRead = curRead - entry.lastReadBytes
		}
		if entry.lastWriteBytes > 0 && curWrite >= entry.lastWriteBytes {
			dWrite = curWrite - entry.lastWriteBytes
		}
		entry.lastReadBytes = curRead
		entry.lastWriteBytes = curWrite

		entry.downWindow[entry.winIdx] = dRead
		entry.upWindow[entry.winIdx] = dWrite
		entry.winIdx = (entry.winIdx + 1) % len(entry.downWindow)

		var sumDown, sumUp int64
		for i := range entry.downWindow {
			sumDown += entry.downWindow[i]
			sumUp += entry.upWindow[i]
		}
		entry.downSpeed = sumDown / int64(len(entry.downWindow))
		entry.upSpeed = sumUp / int64(len(entry.upWindow))

		// OCP-02: if content publishing is explicitly enabled, schedule bounded background indexing
		// once a BT task reaches 100% completion, with automatic retry backoff on transient errors.
		if e.accelPublishCont && !entry.paused && entry.torrent.Info() != nil &&
			entry.torrent.Length() > 0 && entry.torrent.BytesCompleted() >= entry.torrent.Length() &&
			!e.indexedTasks[entry.id] && !e.indexingTasks[entry.id] &&
			time.Now().After(e.indexRetryAfter[entry.id]) {
			e.indexingTasks[entry.id] = true
			go e.indexCompletedTorrent(entry.id)
		}
	}

	for id, ht := range e.httpTasks {
		cur := ht.downloaded.Load()
		prev := e.httpPrev[id]
		var spd int64
		if prev > 0 && cur >= prev {
			spd = cur - prev
		}
		e.httpPrev[id] = cur
		ht.mu.Lock()
		if ht.status == "downloading" {
			ht.speed = spd
		} else {
			ht.speed = 0
		}
		ht.mu.Unlock()
	}
}

func (e *Engine) addWebSeedsLocked(entry *btTaskEntry, urls []string, provider string, expiresAt int64) int {
	if entry.webSeedSet == nil {
		entry.webSeedSet = make(map[string]struct{})
	}
	now := time.Now().Unix()
	if expiresAt > 0 && now >= expiresAt {
		return 0
	}
	cleaned := cleanURLs(urls)
	var toAdd []string
	for _, u := range cleaned {
		if _, exists := entry.webSeedSet[u]; exists {
			continue
		}
		entry.webSeedSet[u] = struct{}{}
		entry.webSeeds = append(entry.webSeeds, u)
		entry.sources = append(entry.sources, DynamicSource{
			Kind:      "webseed",
			URL:       u,
			Provider:  provider,
			AddedAt:   now,
			ExpiresAt: expiresAt,
		})
		toAdd = append(toAdd, u)
	}
	if len(toAdd) > 0 && entry.torrent != nil {
		entry.torrent.AddWebSeeds(toAdd)
	}
	return len(toAdd)
}

func (e *Engine) addTrackersLocked(entry *btTaskEntry, urls []string, provider string, expiresAt int64) int {
	if entry.trackerSet == nil {
		entry.trackerSet = make(map[string]struct{})
	}
	now := time.Now().Unix()
	if expiresAt > 0 && now >= expiresAt {
		return 0
	}
	var newTiers [][]string
	for _, u := range urls {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		if _, exists := entry.trackerSet[u]; exists {
			continue
		}
		entry.trackerSet[u] = struct{}{}
		newTiers = append(newTiers, []string{u})
		if provider != "tracker-pool" {
			entry.sources = append(entry.sources, DynamicSource{
				Kind:      "tracker",
				URL:       u,
				Provider:  provider,
				AddedAt:   now,
				ExpiresAt: expiresAt,
			})
		}
	}
	if len(newTiers) > 0 && entry.torrent != nil {
		entry.torrent.AddTrackers(newTiers)
	}
	entry.trackerCount = len(entry.trackerSet)
	return len(newTiers)
}

// InjectDynamicSources injects deduplicated, non-expired dynamic sources (webseed/tracker) into a BT task.
func (e *Engine) InjectDynamicSources(taskID string, sources []DynamicSource) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return 0, fmt.Errorf("BT task not found")
	}
	now := time.Now().Unix()
	added := 0
	for _, src := range sources {
		if src.ExpiresAt > 0 && now >= src.ExpiresAt {
			continue
		}
		provider := strings.TrimSpace(src.Provider)
		if provider == "" {
			provider = "dynamic"
		}
		switch strings.ToLower(strings.TrimSpace(src.Kind)) {
		case "webseed", "edge", "http-mirror":
			added += e.addWebSeedsLocked(entry, []string{src.URL}, provider, src.ExpiresAt)
		case "tracker":
			added += e.addTrackersLocked(entry, []string{src.URL}, provider, src.ExpiresAt)
		}
	}
	return added, nil
}

func (e *Engine) AddMagnet(ctx context.Context, magnetURI string, webSeeds []string) (*TaskSnapshot, error) {
	return e.addMagnetWithSelection(ctx, magnetURI, webSeeds, nil)
}

func (e *Engine) addMagnetWithSelection(ctx context.Context, magnetURI string, webSeeds []string, selectedFiles map[int]bool) (*TaskSnapshot, error) {
	magnetURI = strings.TrimSpace(magnetURI)
	infoHash, magnetTrackers, displayName, err := ParseMagnetInfoHash(magnetURI)
	if err != nil {
		return nil, err
	}

	// Deduplicate by infoHash
	e.mu.RLock()
	if existing, ok := e.btTasks[infoHash]; ok {
		snap := e.buildBTSnapshotLocked(existing)
		e.mu.RUnlock()
		return &snap, nil
	}
	e.mu.RUnlock()

	// Fast synchronous path: check local disk .torrent cache (<1ms).
	// On local miss, start magnet/DHT immediately and race remote metadata providers in the background
	// so task creation and DHT are never blocked by slow/hanging mirrors (CORE-04).
	var t *torrent.Torrent
	metaSource := "dht-peer"
	needRemoteRace := false
	if mi, localErr := e.metaCache.LoadLocal(infoHash); localErr == nil && mi != nil {
		if added, addErr := e.client.AddTorrent(mi); addErr == nil {
			t = added
			metaSource = "local-cache"
		}
	}

	if t == nil {
		added, addErr := e.client.AddMagnet(magnetURI)
		if addErr != nil {
			return nil, fmt.Errorf("add magnet: %w", addErr)
		}
		t = added
		needRemoteRace = true
	}

	selMap := make(map[int]bool)
	for k, v := range selectedFiles {
		selMap[k] = v
	}

	entry := &btTaskEntry{
		id:             infoHash,
		kind:           "magnet",
		uri:            magnetURI,
		displayName:    displayName,
		metadataSource: metaSource,
		torrent:        t,
		webSeedSet:     make(map[string]struct{}),
		trackerSet:     make(map[string]struct{}),
		createdAt:      time.Now(),
		selectedFiles:  selMap,
	}

	e.mu.Lock()
	e.addTrackersLocked(entry, magnetTrackers, "magnet", 0)
	e.addTrackersLocked(entry, e.trackerPool.List(), "tracker-pool", 0)
	e.addWebSeedsLocked(entry, webSeeds, "manual", 0)
	e.btTasks[infoHash] = entry
	snap := e.buildBTSnapshotLocked(entry)
	e.mu.Unlock()
	e.saveTasks()

	if needRemoteRace {
		go e.raceRemoteMetadata(entry)
	}
	go e.onTorrentReady(entry)
	return &snap, nil
}

func (e *Engine) raceRemoteMetadata(entry *btTaskEntry) {
	if entry.torrent == nil || entry.torrent.Info() != nil {
		return
	}
	raceCtx, cancel := context.WithCancel(e.ctx)
	defer cancel()

	// Cancel remote provider lookups as soon as DHT/peer resolves metadata.
	go func() {
		select {
		case <-entry.torrent.GotInfo():
			cancel()
		case <-raceCtx.Done():
		}
	}()

	start := time.Now()
	mi, src, err := e.metaCache.LookupRemote(raceCtx, entry.id)
	if err != nil || mi == nil {
		return
	}

	e.mu.Lock()
	cur, exists := e.btTasks[entry.id]
	if !exists || cur != entry {
		e.mu.Unlock()
		return
	}
	if entry.torrent.Info() != nil {
		e.mu.Unlock()
		return
	}
	e.mu.Unlock()

	// Merge resolved MetaInfo into the already-running magnet torrent (unblocks GotInfo).
	if _, addErr := e.client.AddTorrent(mi); addErr == nil {
		e.mu.Lock()
		if cur, ok := e.btTasks[entry.id]; ok && cur == entry {
			entry.metadataSource = src
		}
		e.mu.Unlock()
		e.logEvent("METADATA_HIT id=%s provider=%s elapsed=%s",
			entry.id[:minInt(12, len(entry.id))], src, time.Since(start).Round(time.Millisecond))
	}
}

func (e *Engine) AddTorrentBytes(data []byte, webSeeds []string) (*TaskSnapshot, error) {
	mi, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("invalid .torrent file: %w", err)
	}
	infoHash := strings.ToLower(mi.HashInfoBytes().HexString())
	_ = e.metaCache.SaveLocal(infoHash, mi)

	e.mu.RLock()
	if existing, ok := e.btTasks[infoHash]; ok {
		snap := e.buildBTSnapshotLocked(existing)
		e.mu.RUnlock()
		return &snap, nil
	}
	e.mu.RUnlock()

	t, err := e.client.AddTorrent(mi)
	if err != nil {
		return nil, fmt.Errorf("add torrent: %w", err)
	}

	entry := &btTaskEntry{
		id:             infoHash,
		kind:           "torrent",
		uri:            "magnet:?xt=urn:btih:" + infoHash,
		metadataSource: "torrent-file",
		torrent:        t,
		webSeedSet:     make(map[string]struct{}),
		trackerSet:     make(map[string]struct{}),
		createdAt:      time.Now(),
		selectedFiles:  make(map[int]bool),
	}

	e.mu.Lock()
	e.addTrackersLocked(entry, e.trackerPool.List(), "tracker-pool", 0)
	e.addWebSeedsLocked(entry, webSeeds, "manual", 0)
	e.btTasks[infoHash] = entry
	snap := e.buildBTSnapshotLocked(entry)
	e.mu.Unlock()
	e.saveTasks()

	go e.onTorrentReady(entry)
	return &snap, nil
}

func (e *Engine) onTorrentReady(entry *btTaskEntry) {
	select {
	case <-e.ctx.Done():
		return
	case <-entry.torrent.GotInfo():
	}

	// Persist resolved metadata to local cache for instant future loads
	mi := entry.torrent.Metainfo()
	_ = e.metaCache.SaveLocal(entry.id, &mi)

	e.mu.Lock()
	if !entry.paused {
		files := entry.torrent.Files()
		hasSavedSelection := len(entry.selectedFiles) > 0
		if !hasSavedSelection {
			entry.torrent.DownloadAll()
		}
		for i, f := range files {
			selected := true
			if hasSavedSelection {
				if sel, ok := entry.selectedFiles[i]; ok {
					selected = sel
				}
			}
			entry.selectedFiles[i] = selected
			if selected {
				if hasSavedSelection {
					f.Download()
				}
				if IsPlayableMedia(f.DisplayPath()) {
					BoostMediaHeaderAndFooter(entry.torrent, f)
				}
			} else {
				f.SetPriority(torrent.PiecePriorityNone)
			}
		}
	}
	accelClient := e.accelClient
	publishMeta := e.accelEnabled && e.accelPublishMeta
	lookupIndex := e.accelEnabled && accelClient != nil
	feedEnabled := e.accelEnabled && e.accelFeedEnabled && accelClient != nil
	e.mu.Unlock()

	// OCP-01: optionally publish resolved .torrent metadata to Control Plane (async, non-fatal)
	if publishMeta && accelClient != nil {
		miCopy := mi
		taskID := entry.id
		go func() {
			if err := accelClient.PublishMetadata(e.ctx, taskID, &miCopy); err != nil {
				e.logEvent("ACCEL_META_PUBLISH_ERR id=%s err=%v", taskID[:minInt(12, len(taskID))], err)
			} else {
				e.logEvent("ACCEL_META_PUBLISHED id=%s", taskID[:minInt(12, len(taskID))])
			}
		}()
	}

	// OCP-02: optionally query Content Index for WebSeed/Edge sources and inject them
	if lookupIndex {
		taskID := entry.id
		go func() {
			manifest, err := accelClient.LookupByInfoHash(e.ctx, taskID)
			if err != nil || manifest == nil || len(manifest.Sources) == 0 {
				return
			}
			const maxInjected = 8
			var dyn []DynamicSource
			for _, src := range manifest.Sources {
				if len(dyn) >= maxInjected {
					break
				}
				kind := src.Kind
				if kind == "" || kind == "seedbox" {
					kind = "webseed"
				}
				dyn = append(dyn, DynamicSource{
					Kind:      kind,
					URL:       src.URL,
					Provider:  "registry",
					ExpiresAt: src.ExpiresAt,
				})
			}
			if n, injErr := e.InjectDynamicSources(taskID, dyn); injErr == nil && n > 0 {
				e.logEvent("ACCEL_SOURCES_INJECTED id=%s count=%d", taskID[:minInt(12, len(taskID))], n)
			}
		}()
	}

	// OCP-03: run continuous background signed ResourceFeed refresh loop with token refresh & backoff
	if feedEnabled {
		go e.feedLoopForTask(entry.id)
	}
}

func (e *Engine) feedLoopForTask(taskID string) {
	backoff := 5 * time.Second
	var (
		entToken string
		entExp   int64
		pubKey   ed25519.PublicKey
	)

	for {
		if e.ctx.Err() != nil {
			return
		}
		e.mu.RLock()
		entry, exists := e.btTasks[taskID]
		if !exists || entry.torrent == nil {
			e.mu.RUnlock()
			return
		}
		// Stop refreshing once the torrent is completely downloaded
		if entry.torrent.Info() != nil && entry.torrent.Length() > 0 && entry.torrent.BytesCompleted() >= entry.torrent.Length() {
			e.mu.RUnlock()
			return
		}
		client := e.accelClient
		enabled := e.accelEnabled && e.accelFeedEnabled && client != nil
		pinnedPubKey := e.accelFeedPubKey
		lastSeq := entry.lastFeedSeq
		e.mu.RUnlock()

		if !enabled {
			return
		}

		// Resolve or use pinned Ed25519 public key
		if len(pubKey) != ed25519.PublicKeySize {
			var err error
			if pinnedPubKey != "" {
				pubKey, err = accel.ParsePublicKeyBase64(pinnedPubKey)
			} else {
				pubKey, err = client.FetchPublicKey(e.ctx)
			}
			if err != nil {
				e.logEvent("ACCEL_FEED_PUBKEY_ERR id=%s err=%v", taskID[:minInt(12, len(taskID))], err)
				if !sleepContext(e.ctx, backoff) {
					return
				}
				if backoff < 2*time.Minute {
					backoff *= 2
				}
				continue
			}
		}

		// Refresh entitlement token before expiry (60s margin)
		now := time.Now().Unix()
		if entToken == "" || now >= entExp-60 {
			if tok, claims, err := client.RefreshEntitlement(e.ctx, "downloader-client"); err == nil && tok != "" {
				entToken = tok
				entExp = claims.Exp
			}
		}

		feed, err := client.FetchFeed(e.ctx, "btih:"+taskID, entToken, pubKey, lastSeq)
		if err != nil {
			e.logEvent("ACCEL_FEED_ERR id=%s err=%v", taskID[:minInt(12, len(taskID))], err)
			if !sleepContext(e.ctx, backoff) {
				return
			}
			if backoff < 2*time.Minute {
				backoff *= 2
			}
			continue
		}

		backoff = 5 * time.Second
		if n, applyErr := e.ApplyVerifiedFeed(taskID, feed, pubKey); applyErr == nil && n > 0 {
			e.logEvent("ACCEL_FEED_APPLIED id=%s seq=%d count=%d", taskID[:minInt(12, len(taskID))], feed.Sequence, n)
		}

		// Compute next refresh interval based on feed/resource TTL (clamped to [30s, 5m])
		waitDur := 60 * time.Second
		if ttlSec := feed.ExpiresAt - time.Now().Unix(); ttlSec > 0 {
			half := time.Duration(ttlSec/2) * time.Second
			if half < 30*time.Second {
				half = 30 * time.Second
			}
			if half > 5*time.Minute {
				half = 5 * time.Minute
			}
			waitDur = half
		}
		if !sleepContext(e.ctx, waitDur) {
			return
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// ApplyVerifiedFeed verifies a ResourceFeed's Ed25519 signature, taskKey binding, TTL,
// and monotonic sequence, injects deduplicated resources, and only advances lastFeedSeq on success.
func (e *Engine) ApplyVerifiedFeed(taskID string, feed *accel.ResourceFeed, pubKey ed25519.PublicKey) (int, error) {
	now := time.Now().Unix()
	e.mu.RLock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		e.mu.RUnlock()
		return 0, fmt.Errorf("BT task not found")
	}
	lastSeq := entry.lastFeedSeq
	e.mu.RUnlock()

	if err := accel.VerifyFeed(feed, "btih:"+taskID, pubKey, now, lastSeq); err != nil {
		return 0, err
	}

	var dyn []DynamicSource
	for _, res := range feed.Resources {
		exp := feed.ExpiresAt
		if res.TTL > 0 {
			exp = now + res.TTL
		}
		dyn = append(dyn, DynamicSource{
			Kind:      res.Kind,
			URL:       res.URL,
			Provider:  "feed",
			ExpiresAt: exp,
		})
	}
	n, err := e.InjectDynamicSources(taskID, dyn)
	if err != nil {
		return 0, err
	}

	e.mu.Lock()
	if cur, exists := e.btTasks[taskID]; exists && feed.Sequence > cur.lastFeedSeq {
		cur.lastFeedSeq = feed.Sequence
	}
	e.mu.Unlock()
	return n, nil
}

func (e *Engine) indexCompletedTorrent(taskID string) {
	markDone := func(success bool) {
		e.mu.Lock()
		delete(e.indexingTasks, taskID)
		if success {
			e.indexedTasks[taskID] = true
			delete(e.indexRetryAfter, taskID)
		} else {
			e.indexRetryAfter[taskID] = time.Now().Add(30 * time.Second)
		}
		e.mu.Unlock()
	}

	if e.hashSem != nil {
		select {
		case e.hashSem <- struct{}{}:
			defer func() { <-e.hashSem }()
		case <-e.ctx.Done():
			markDone(false)
			return
		}
	}

	e.mu.RLock()
	entry, ok := e.btTasks[taskID]
	if !ok || entry.torrent == nil || entry.torrent.Info() == nil {
		e.mu.RUnlock()
		markDone(false)
		return
	}
	t := entry.torrent
	downloadDir := e.runtimeDownloadDirLocked()
	localStore := e.accelContentStore
	remoteClient := e.accelClient
	e.mu.RUnlock()

	files := t.Files()
	manifest := accel.ContentManifest{
		InfoHash:  taskID,
		Name:      t.Name(),
		CreatedAt: time.Now().Unix(),
		Files:     make([]accel.ContentFileEntry, 0, len(files)),
	}

	for _, f := range files {
		fullPath := filepath.Join(downloadDir, f.Path())
		hr, err := accel.ComputeFileHash(e.ctx, fullPath, false)
		if err != nil {
			e.logEvent("ACCEL_HASH_ERR id=%s file=%q err=%v", taskID[:minInt(12, len(taskID))], f.DisplayPath(), err)
			markDone(false)
			return
		}
		manifest.Files = append(manifest.Files, accel.ContentFileEntry{
			Path:   f.DisplayPath(),
			Length: hr.Length,
			SHA256: hr.SHA256,
		})
		if localStore != nil {
			_ = localStore.RegisterLocalFile(hr.SHA256, fullPath, hr.Length)
		}
	}

	if localStore != nil {
		_ = localStore.Announce(manifest)
	}
	if remoteClient != nil {
		if err := remoteClient.AnnounceContent(e.ctx, manifest); err != nil {
			e.logEvent("ACCEL_INDEX_ANNOUNCE_ERR id=%s err=%v", taskID[:minInt(12, len(taskID))], err)
			markDone(false)
			return
		}
		e.logEvent("ACCEL_INDEX_ANNOUNCED id=%s files=%d", taskID[:minInt(12, len(taskID))], len(manifest.Files))
	}
	markDone(true)
}

func (e *Engine) AddHTTP(rawURL string) (*TaskSnapshot, error) {
	id := randomID()

	e.mu.Lock()
	reserved := make(map[string]struct{}, len(e.httpTasks))
	for _, existing := range e.httpTasks {
		if existing.SavePath != "" {
			reserved[existing.SavePath] = struct{}{}
		}
	}
	downloadDir := e.runtimeDownloadDirLocked()
	stateDir := e.stateDir
	ht, err := NewHTTPTaskWithState(id, rawURL, downloadDir, stateDir, reserved)
	if err != nil {
		e.mu.Unlock()
		return nil, err
	}
	e.httpTasks[id] = ht
	e.mu.Unlock()

	ht.Start(e.ctx)
	e.saveTasks()

	e.mu.RLock()
	snap := e.buildHTTPSnapshotLocked(ht)
	e.mu.RUnlock()
	return &snap, nil
}

func (e *Engine) InjectWebSeeds(taskID string, urls []string) error {
	cleaned := cleanURLs(urls)
	if len(cleaned) == 0 {
		return fmt.Errorf("no valid HTTP/HTTPS webseed URLs provided")
	}
	e.mu.Lock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		e.mu.Unlock()
		return fmt.Errorf("BT task not found")
	}
	e.addWebSeedsLocked(entry, cleaned, "manual", 0)
	e.mu.Unlock()
	e.saveTasks()
	return nil
}

func (e *Engine) InjectTrackers(taskID string, urls []string) error {
	var valid []string
	for _, u := range urls {
		if u = strings.TrimSpace(u); u != "" {
			valid = append(valid, u)
		}
	}
	if len(valid) == 0 {
		return fmt.Errorf("no valid tracker URLs provided")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return fmt.Errorf("BT task not found")
	}
	e.addTrackersLocked(entry, valid, "manual", 0)
	return nil
}

// ReannounceTask re-injects the latest curated tracker pool into a BT task to force fresh peer discovery.
func (e *Engine) ReannounceTask(taskID string) error {
	tiers := e.trackerPool.Tiers()
	urls := e.trackerPool.List()
	e.mu.Lock()
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return fmt.Errorf("BT task not found")
	}
	// Force re-announce with full pool while keeping trackerSet/trackerCount deduplicated.
	entry.torrent.AddTrackers(tiers)
	e.addTrackersLocked(entry, urls, "tracker-pool", 0)
	e.logEvent("REANNOUNCE id=%s trackers=%d", taskID[:minInt(12, len(taskID))], entry.trackerCount)
	return nil
}

func (e *Engine) SetFileSelected(taskID string, fileIdx int, selected bool) error {
	e.mu.Lock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		e.mu.Unlock()
		return fmt.Errorf("BT task not found")
	}
	if entry.torrent.Info() == nil {
		e.mu.Unlock()
		return fmt.Errorf("metadata not yet resolved")
	}
	files := entry.torrent.Files()
	if fileIdx < 0 || fileIdx >= len(files) {
		e.mu.Unlock()
		return fmt.Errorf("invalid file index")
	}
	entry.selectedFiles[fileIdx] = selected
	if selected {
		files[fileIdx].Download()
		if IsPlayableMedia(files[fileIdx].DisplayPath()) {
			BoostMediaHeaderAndFooter(entry.torrent, files[fileIdx])
		}
	} else {
		files[fileIdx].SetPriority(torrent.PiecePriorityNone)
	}
	e.mu.Unlock()
	e.saveTasks()
	return nil
}

func (e *Engine) PauseTask(taskID string) error {
	e.mu.Lock()
	if entry, ok := e.btTasks[taskID]; ok {
		entry.paused = true
		entry.downSpeed = 0
		entry.upSpeed = 0
		entry.torrent.DisallowDataDownload()
		entry.torrent.DisallowDataUpload()
		e.mu.Unlock()
		e.saveTasks()
		return nil
	}
	if ht, ok := e.httpTasks[taskID]; ok {
		e.mu.Unlock()
		ht.Pause()
		e.saveTasks()
		return nil
	}
	e.mu.Unlock()
	return fmt.Errorf("task not found")
}

func (e *Engine) ResumeTask(taskID string) error {
	e.mu.Lock()
	if entry, ok := e.btTasks[taskID]; ok {
		entry.paused = false
		entry.torrent.AllowDataDownload()
		entry.torrent.AllowDataUpload()
		if entry.torrent.Info() != nil {
			files := entry.torrent.Files()
			for i, f := range files {
				if sel, exists := entry.selectedFiles[i]; !exists || sel {
					f.Download()
				}
			}
		}
		e.mu.Unlock()
		e.saveTasks()
		return nil
	}
	if ht, ok := e.httpTasks[taskID]; ok {
		e.mu.Unlock()
		ht.Start(e.ctx)
		e.saveTasks()
		return nil
	}
	e.mu.Unlock()
	return fmt.Errorf("task not found")
}

func removeEmptyParentDirs(baseDir, filePath string) {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return
	}
	dir := filepath.Dir(filePath)
	for {
		absDir, err := filepath.Abs(dir)
		if err != nil || absDir == absBase || !isPathWithinDir(absBase, absDir) {
			return
		}
		if err := os.Remove(absDir); err != nil {
			// Directory not empty or cannot be removed
			return
		}
		dir = filepath.Dir(absDir)
	}
}

func (e *Engine) RemoveTask(taskID string, deleteFiles bool) error {
	e.mu.Lock()
	if entry, ok := e.btTasks[taskID]; ok {
		var filesToDelete []string
		downloadDir := e.runtimeDownloadDirLocked()
		if deleteFiles && entry.torrent.Info() != nil {
			for _, f := range entry.torrent.Files() {
				filesToDelete = append(filesToDelete, filepath.Join(downloadDir, f.Path()))
			}
		}
		entry.torrent.Drop()
		delete(e.btTasks, taskID)
		e.mu.Unlock()
		for _, p := range filesToDelete {
			_ = os.Remove(p)
			removeEmptyParentDirs(downloadDir, p)
		}
		e.saveTasks()
		return nil
	}
	if ht, ok := e.httpTasks[taskID]; ok {
		delete(e.httpTasks, taskID)
		delete(e.httpPrev, taskID)
		e.mu.Unlock()
		ht.StopAndClean(deleteFiles)
		e.saveTasks()
		return nil
	}
	e.mu.Unlock()
	return fmt.Errorf("task not found")
}

func (e *Engine) ListTasks() []TaskSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]TaskSnapshot, 0, len(e.btTasks)+len(e.httpTasks))
	for _, entry := range e.btTasks {
		out = append(out, e.buildBTSnapshotLocked(entry))
	}
	for _, ht := range e.httpTasks {
		out = append(out, e.buildHTTPSnapshotLocked(ht))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt > out[j].CreatedAt
	})
	return out
}

func (e *Engine) GetTask(taskID string) (*TaskSnapshot, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if entry, ok := e.btTasks[taskID]; ok {
		s := e.buildBTSnapshotLocked(entry)
		return &s, true
	}
	if ht, ok := e.httpTasks[taskID]; ok {
		s := e.buildHTTPSnapshotLocked(ht)
		return &s, true
	}
	return nil, false
}

func (e *Engine) GlobalStats() GlobalStats {
	tasks := e.ListTasks()
	var gs GlobalStats
	gs.TotalCount = len(tasks)
	gs.TrackerCount = len(e.trackerPool.List())
	gs.DownloadDir = e.DownloadDir()
	st := e.GetSettings()
	gs.ProxyURL = st.ProxyURL
	gs.RelayURL = st.RelayURL
	gs.HasIPv6 = e.hasIPv6
	if e.client != nil {
		gs.ListenPort = e.client.LocalPort()
		for _, srv := range e.client.DhtServers() {
			if raw, err := json.Marshal(srv.Stats()); err == nil {
				var ds struct {
					GoodNodes int `json:"GoodNodes"`
					Nodes     int `json:"Nodes"`
				}
				if json.Unmarshal(raw, &ds) == nil {
					if ds.GoodNodes > 0 {
						gs.DHTNodes += ds.GoodNodes
					} else {
						gs.DHTNodes += ds.Nodes
					}
				}
			}
		}
	}
	for _, t := range tasks {
		gs.DownloadSpeed += t.DownloadSpeed
		gs.UploadSpeed += t.UploadSpeed
		if t.Status == "downloading" || t.Status == "resolving" {
			gs.ActiveCount++
		}
	}
	return gs
}

func (e *Engine) GetDebugStatus() string {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "=== Downloader Engine Diagnostics (%s) ===\n", time.Now().Format(time.RFC3339))
	if addrs, err := net.LookupHost("tracker.opentrackr.org"); err == nil && len(addrs) > 0 {
		fmt.Fprintf(&buf, "DNS tracker.opentrackr.org -> %v\n", addrs)
		for _, a := range addrs {
			if strings.HasPrefix(a, "198.18.") {
				fmt.Fprintf(&buf, "[WARN] 检测到 Clash/Mihomo Fake-IP (198.18.x.x)！若下载极慢或 0 速度，建议在 Clash 关闭 TUN 或为 downloader-core 放行 DIRECT 且排除 fake-ip-filter。\n")
				break
			}
		}
	}
	fmt.Fprintf(&buf, "Configured Proxy: %q\n", e.GetSettings().ProxyURL)
	fmt.Fprintf(&buf, "Global IPv6 Ready: %v (开启路由器 IPv6 可绕过 IPv4 NAT 显著提升 BT 连通率)\n", e.hasIPv6)
	fmt.Fprintf(&buf, "Tracker Pool Size: %d\n\n", len(e.trackerPool.List()))

	if e.client != nil {
		fmt.Fprintf(&buf, "=== BitTorrent Client Status (Trackers / DHT / Peers) ===\n")
		e.client.WriteStatus(&buf)
	}

	logPath := filepath.Join(e.stateDir, "engine.log")
	if data, err := os.ReadFile(logPath); err == nil && len(data) > 0 {
		lines := strings.Split(string(data), "\n")
		if len(lines) > 80 {
			lines = lines[len(lines)-80:]
		}
		fmt.Fprintf(&buf, "\n=== Recent engine.log (last %d lines) ===\n%s\n", len(lines), strings.Join(lines, "\n"))
	}
	return buf.String()
}

func (e *Engine) ServeStream(w http.ResponseWriter, r *http.Request, taskID string, fileIdx int) error {
	e.mu.RLock()
	if entry, ok := e.btTasks[taskID]; ok {
		t := entry.torrent
		e.mu.RUnlock()
		if t.Info() == nil {
			return fmt.Errorf("metadata not yet resolved")
		}
		files := t.Files()
		if fileIdx < 0 || fileIdx >= len(files) {
			return fmt.Errorf("invalid file index")
		}
		ServeTorrentFileStream(w, r, t, files[fileIdx])
		return nil
	}
	if ht, ok := e.httpTasks[taskID]; ok {
		e.mu.RUnlock()
		ht.ServeStream(w, r)
		return nil
	}
	e.mu.RUnlock()
	return fmt.Errorf("task not found")
}

func (e *Engine) buildBTSnapshotLocked(entry *btTaskEntry) TaskSnapshot {
	t := entry.torrent
	st := t.Stats()
	now := time.Now().Unix()
	var activeSources []DynamicSource
	for _, src := range entry.sources {
		if src.ExpiresAt > 0 && now >= src.ExpiresAt {
			continue
		}
		activeSources = append(activeSources, src)
	}
	snap := TaskSnapshot{
		ID:               entry.id,
		Kind:             entry.kind,
		Name:             entry.displayName,
		MetadataSource:   entry.metadataSource,
		SavePath:         e.runtimeDownloadDirLocked(),
		DownloadSpeed:    entry.downSpeed,
		UploadSpeed:      entry.upSpeed,
		ActivePeers:      st.ActivePeers,
		TotalPeers:       st.TotalPeers,
		ConnectedSeeders: st.ConnectedSeeders,
		TrackerCount:     entry.trackerCount,
		WebSeeds:         append([]string(nil), entry.webSeeds...),
		Sources:          activeSources,
		CreatedAt:        entry.createdAt.Unix(),
	}

	if t.Info() == nil {
		if snap.Name == "" {
			snap.Name = "magnet:" + entry.id[:minInt(12, len(entry.id))] + "..."
		}
		if entry.paused {
			snap.Status = "paused"
		} else {
			snap.Status = "resolving"
		}
		return snap
	}

	snap.Name = t.Name()
	snap.TotalBytes = t.Length()
	snap.CompletedBytes = t.BytesCompleted()
	if snap.TotalBytes > 0 {
		snap.Progress = float64(snap.CompletedBytes) * 100.0 / float64(snap.TotalBytes)
	}
	if entry.paused {
		snap.Status = "paused"
	} else if snap.TotalBytes > 0 && snap.CompletedBytes >= snap.TotalBytes {
		snap.Status = "completed"
	} else {
		snap.Status = "downloading"
		if snap.DownloadSpeed > 0 && snap.TotalBytes > snap.CompletedBytes {
			snap.ETASeconds = (snap.TotalBytes - snap.CompletedBytes) / snap.DownloadSpeed
		}
	}

	files := t.Files()
	snap.Files = make([]FileSnapshot, 0, len(files))
	for i, f := range files {
		comp := f.BytesCompleted()
		length := f.Length()
		var pct float64
		if length > 0 {
			pct = float64(comp) * 100.0 / float64(length)
		}
		sel, exists := entry.selectedFiles[i]
		if !exists {
			sel = true
		}
		snap.Files = append(snap.Files, FileSnapshot{
			Index:          i,
			Path:           f.DisplayPath(),
			Length:         length,
			CompletedBytes: comp,
			Progress:       pct,
			Selected:       sel,
			Playable:       IsPlayableMedia(f.DisplayPath()),
			BrowserNative:  IsBrowserNativeMedia(f.DisplayPath()),
		})
	}
	return snap
}

func (e *Engine) buildHTTPSnapshotLocked(ht *HTTPTask) TaskSnapshot {
	ht.mu.RLock()
	defer ht.mu.RUnlock()
	comp := ht.downloaded.Load()
	var pct float64
	if ht.totalSize > 0 {
		pct = float64(comp) * 100.0 / float64(ht.totalSize)
	}
	var eta int64
	if ht.status == "downloading" && ht.speed > 0 && ht.totalSize > comp {
		eta = (ht.totalSize - comp) / ht.speed
	}
	playable := ht.status != "missing" && IsPlayableMedia(ht.Name)
	browserNative := ht.status != "missing" && IsBrowserNativeMedia(ht.Name)
	return TaskSnapshot{
		ID:             ht.ID,
		Kind:           "http",
		Name:           ht.Name,
		Status:         ht.status,
		Error:          ht.errMsg,
		MetadataSource: "http-direct",
		SavePath:       ht.SavePath,
		TotalBytes:     ht.totalSize,
		CompletedBytes: comp,
		Progress:       pct,
		DownloadSpeed:  ht.speed,
		ETASeconds:     eta,
		ActivePeers:    ht.connections,
		CreatedAt:      ht.CreatedAt.Unix(),
		Files: []FileSnapshot{
			{
				Index:          0,
				Path:           ht.Name,
				Length:         ht.totalSize,
				CompletedBytes: comp,
				Progress:       pct,
				Selected:       true,
				Playable:       playable,
				BrowserNative:  browserNative,
			},
		},
	}
}

func (e *Engine) stateFile() string {
	return filepath.Join(e.stateDir, "tasks.json")
}

func (e *Engine) saveTasks() {
	e.mu.RLock()
	var list []persistedTask
	for _, entry := range e.btTasks {
		var selCopy map[int]bool
		if len(entry.selectedFiles) > 0 {
			selCopy = make(map[int]bool, len(entry.selectedFiles))
			for k, v := range entry.selectedFiles {
				selCopy[k] = v
			}
		}
		list = append(list, persistedTask{
			ID:            entry.id,
			Kind:          entry.kind,
			URI:           entry.uri,
			WebSeeds:      append([]string(nil), entry.webSeeds...),
			Paused:        entry.paused,
			SelectedFiles: selCopy,
		})
	}
	for _, ht := range e.httpTasks {
		ht.mu.RLock()
		st := ht.status
		errMsg := ht.errMsg
		total := ht.totalSize
		ht.mu.RUnlock()
		list = append(list, persistedTask{
			ID:        ht.ID,
			Kind:      "http",
			URI:       ht.URL,
			Paused:    st == "paused",
			Name:      ht.Name,
			SavePath:  ht.SavePath,
			TotalSize: total,
			Status:    st,
			Error:     errMsg,
		})
	}
	e.mu.RUnlock()

	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return
	}
	p := e.stateFile()
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, p)
}

func (e *Engine) restoreTasks() {
	data, err := os.ReadFile(e.stateFile())
	if err != nil {
		return
	}
	var list []persistedTask
	if err := json.Unmarshal(data, &list); err != nil {
		e.logEvent("RESTORE_TASKS_PARSE_ERR err=%v", err)
		return
	}
	for _, item := range list {
		if item.Kind == "magnet" || item.Kind == "torrent" {
			snap, addErr := e.addMagnetWithSelection(e.ctx, item.URI, item.WebSeeds, item.SelectedFiles)
			if addErr == nil && snap != nil && item.Paused {
				_ = e.PauseTask(snap.ID)
			}
		} else if item.Kind == "http" && item.URI != "" {
			id := item.ID
			if id == "" {
				id = randomID()
			}
			status := item.Status
			if status == "" {
				if item.Paused {
					status = "paused"
				} else {
					status = "downloading"
				}
			}
			ht, err := RestoreHTTPTask(id, item.URI, item.Name, item.SavePath, e.DownloadDir(), e.stateDir, item.TotalSize, status, item.Error)
			if err != nil {
				continue
			}
			e.mu.Lock()
			e.httpTasks[id] = ht
			e.mu.Unlock()
			if status == "downloading" && !item.Paused {
				ht.Start(e.ctx)
			}
		}
	}
}

func cleanURLs(urls []string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, u := range urls {
		u = strings.TrimSpace(u)
		if (strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://")) && u != "" {
			if _, ok := seen[u]; !ok {
				seen[u] = struct{}{}
				out = append(out, u)
			}
		}
	}
	return out
}

func randomID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
