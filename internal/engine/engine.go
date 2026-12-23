package engine

import (
	"bytes"
	"context"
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

type TaskSnapshot struct {
	ID               string         `json:"id"`
	Kind             string         `json:"kind"` // magnet, torrent, http
	Name             string         `json:"name"`
	Status           string         `json:"status"` // resolving, downloading, seeding, paused, completed, error
	Error            string         `json:"error,omitempty"`
	MetadataSource   string         `json:"metadataSource,omitempty"`
	SavePath         string         `json:"savePath"`
	TotalBytes       int64          `json:"totalBytes"`
	CompletedBytes   int64          `json:"completedBytes"`
	Progress         float64        `json:"progress"`
	DownloadSpeed    int64          `json:"downloadSpeed"`
	UploadSpeed      int64          `json:"uploadSpeed"`
	ETASeconds       int64          `json:"etaSeconds"`
	ActivePeers      int            `json:"activePeers"`
	TotalPeers       int            `json:"totalPeers"`
	ConnectedSeeders int            `json:"connectedSeeders"`
	TrackerCount     int            `json:"trackerCount"`
	WebSeeds         []string       `json:"webSeeds,omitempty"`
	CreatedAt        int64          `json:"createdAt"`
	Files            []FileSnapshot `json:"files,omitempty"`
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
	ProxyURL    string `json:"proxyUrl"`
	DownloadDir string `json:"downloadDir"`
	ListenPort  int    `json:"listenPort"`
	RelayURL    string `json:"relayUrl"`
	RelayToken  string `json:"relayToken"`
}

type persistedTask struct {
	ID       string   `json:"id"`
	Kind     string   `json:"kind"`
	URI      string   `json:"uri"`
	WebSeeds []string `json:"webSeeds,omitempty"`
	Paused   bool     `json:"paused,omitempty"`
}

type btTaskEntry struct {
	id             string
	kind           string
	uri            string
	displayName    string
	metadataSource string
	torrent        *torrent.Torrent
	webSeeds       []string
	trackerCount   int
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
	mu          sync.RWMutex
	client      *torrent.Client
	metaCache   *MetadataCache
	trackerPool *TrackerPool
	downloadDir string
	stateDir    string
	proxyURL    string
	relayURL    string
	relayToken  string
	listenPort  int
	maxUploadKB int
	hasIPv6     bool

	btTasks   map[string]*btTaskEntry
	httpTasks map[string]*HTTPTask
	httpPrev  map[string]int64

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
		trackerPool: NewTrackerPool(),
		downloadDir: downloadDir,
		stateDir:    stateDir,
		listenPort:  51413,
		maxUploadKB: maxUploadKB,
		hasIPv6:     HasGlobalIPv6(),
		btTasks:     make(map[string]*btTaskEntry),
		httpTasks:   make(map[string]*HTTPTask),
		httpPrev:    make(map[string]int64),
		ctx:         ctx,
		cancel:      cancel,
	}
	e.loadSettings()

	metaCache, err := NewMetadataCache(stateDir)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init metadata cache: %w", err)
	}
	e.metaCache = metaCache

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

	e.logEvent("ENGINE_START listenPort=%d configuredPort=%d maxUploadKB=%d hasIPv6=%v proxy=%q downloadDir=%q",
		client.LocalPort(), e.listenPort, e.maxUploadKB, e.hasIPv6, e.proxyURL, e.downloadDir)
	if addrs, dnsErr := net.LookupHost("tracker.opentrackr.org"); dnsErr == nil {
		e.logEvent("DNS_CHECK tracker.opentrackr.org -> %v", addrs)
	}

	e.trackerPool.RefreshAsync(ctx, func(tiers [][]string) {
		e.mu.RLock()
		for _, entry := range e.btTasks {
			if entry.torrent != nil {
				entry.torrent.AddTrackers(tiers)
				entry.trackerCount = len(tiers)
			}
		}
		e.mu.RUnlock()
		e.logEvent("TRACKER_POOL_REFRESHED count=%d", len(tiers))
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
		ProxyURL:    e.proxyURL,
		DownloadDir: e.downloadDir,
		ListenPort:  e.listenPort,
		RelayURL:    e.relayURL,
		RelayToken:  e.relayToken,
	}
}

func (e *Engine) UpdateSettings(s Settings) error {
	p := strings.TrimSpace(s.ProxyURL)
	if p != "" {
		check := p
		if !strings.Contains(check, "://") {
			check = "http://" + check
		}
		if _, err := url.Parse(check); err != nil {
			return fmt.Errorf("invalid proxy URL: %w", err)
		}
		p = check
	}
	rURL := strings.TrimRight(strings.TrimSpace(s.RelayURL), "/")
	if rURL != "" {
		if !strings.Contains(rURL, "://") {
			rURL = "http://" + rURL
		}
		if _, err := url.Parse(rURL); err != nil {
			return fmt.Errorf("invalid relay URL: %w", err)
		}
	}
	if s.ListenPort < 0 || s.ListenPort > 65535 {
		return fmt.Errorf("invalid listenPort: %d", s.ListenPort)
	}
	e.mu.Lock()
	e.proxyURL = p
	e.relayURL = rURL
	e.relayToken = strings.TrimSpace(s.RelayToken)
	if s.ListenPort >= 0 {
		e.listenPort = s.ListenPort
	}
	if p != "" {
		_ = os.Setenv("HTTP_PROXY", p)
		_ = os.Setenv("HTTPS_PROXY", p)
	} else {
		_ = os.Unsetenv("HTTP_PROXY")
		_ = os.Unsetenv("HTTPS_PROXY")
	}
	e.mu.Unlock()
	e.saveSettings()
	return nil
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
	e.relayURL = strings.TrimRight(strings.TrimSpace(s.RelayURL), "/")
	e.relayToken = strings.TrimSpace(s.RelayToken)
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
	for _, ht := range e.httpTasks {
		ht.Pause()
	}
	e.mu.Unlock()
	e.saveTasks()
	if e.client != nil {
		e.client.Close()
	}
}

func (e *Engine) DownloadDir() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.downloadDir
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

func (e *Engine) AddMagnet(ctx context.Context, magnetURI string, webSeeds []string) (*TaskSnapshot, error) {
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

	// Fast path: check local + public .torrent metadata cache before falling back to DHT.
	var t *torrent.Torrent
	metaSource := "dht-peer"
	if mi, src, cacheErr := e.metaCache.LookupPublicCache(ctx, infoHash); cacheErr == nil && mi != nil {
		if added, addErr := e.client.AddTorrent(mi); addErr == nil {
			t = added
			metaSource = src
		}
	}

	if t == nil {
		added, addErr := e.client.AddMagnet(magnetURI)
		if addErr != nil {
			return nil, fmt.Errorf("add magnet: %w", addErr)
		}
		t = added
	}

	// Merge original magnet trackers + curated public tracker pool
	var allTiers [][]string
	for _, tr := range magnetTrackers {
		if strings.TrimSpace(tr) != "" {
			allTiers = append(allTiers, []string{strings.TrimSpace(tr)})
		}
	}
	allTiers = append(allTiers, e.trackerPool.Tiers()...)
	t.AddTrackers(allTiers)

	cleanedSeeds := cleanURLs(webSeeds)
	if len(cleanedSeeds) > 0 {
		t.AddWebSeeds(cleanedSeeds)
	}

	entry := &btTaskEntry{
		id:             infoHash,
		kind:           "magnet",
		uri:            magnetURI,
		displayName:    displayName,
		metadataSource: metaSource,
		torrent:        t,
		webSeeds:       cleanedSeeds,
		trackerCount:   len(allTiers),
		createdAt:      time.Now(),
		selectedFiles:  make(map[int]bool),
	}

	e.mu.Lock()
	e.btTasks[infoHash] = entry
	snap := e.buildBTSnapshotLocked(entry)
	e.mu.Unlock()
	e.saveTasks()

	go e.onTorrentReady(entry)
	return &snap, nil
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
	tiers := e.trackerPool.Tiers()
	t.AddTrackers(tiers)

	cleanedSeeds := cleanURLs(webSeeds)
	if len(cleanedSeeds) > 0 {
		t.AddWebSeeds(cleanedSeeds)
	}

	entry := &btTaskEntry{
		id:             infoHash,
		kind:           "torrent",
		uri:            "magnet:?xt=urn:btih:" + infoHash,
		metadataSource: "torrent-file",
		torrent:        t,
		webSeeds:       cleanedSeeds,
		trackerCount:   len(tiers),
		createdAt:      time.Now(),
		selectedFiles:  make(map[int]bool),
	}

	e.mu.Lock()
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
		entry.torrent.DownloadAll()
		for i, f := range entry.torrent.Files() {
			entry.selectedFiles[i] = true
			if IsPlayableMedia(f.DisplayPath()) {
				BoostMediaHeaderAndFooter(entry.torrent, f)
			}
		}
	}
	e.mu.Unlock()
}

func (e *Engine) AddHTTP(rawURL string) (*TaskSnapshot, error) {
	id := randomID()
	ht, err := NewHTTPTask(id, rawURL, e.DownloadDir())
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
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
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return fmt.Errorf("BT task not found")
	}
	entry.torrent.AddWebSeeds(cleaned)
	entry.webSeeds = append(entry.webSeeds, cleaned...)
	return nil
}

func (e *Engine) InjectTrackers(taskID string, urls []string) error {
	var tiers [][]string
	for _, u := range urls {
		u = strings.TrimSpace(u)
		if u != "" {
			tiers = append(tiers, []string{u})
		}
	}
	if len(tiers) == 0 {
		return fmt.Errorf("no valid tracker URLs provided")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return fmt.Errorf("BT task not found")
	}
	entry.torrent.AddTrackers(tiers)
	entry.trackerCount += len(tiers)
	return nil
}

// ReannounceTask re-injects the latest curated tracker pool into a BT task to force fresh peer discovery.
func (e *Engine) ReannounceTask(taskID string) error {
	tiers := e.trackerPool.Tiers()
	e.mu.Lock()
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return fmt.Errorf("BT task not found")
	}
	entry.torrent.AddTrackers(tiers)
	entry.trackerCount = len(tiers)
	e.logEvent("REANNOUNCE id=%s trackers=%d", taskID[:minInt(12, len(taskID))], len(tiers))
	return nil
}

func (e *Engine) SetFileSelected(taskID string, fileIdx int, selected bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	entry, ok := e.btTasks[taskID]
	if !ok {
		return fmt.Errorf("BT task not found")
	}
	if entry.torrent.Info() == nil {
		return fmt.Errorf("metadata not yet resolved")
	}
	files := entry.torrent.Files()
	if fileIdx < 0 || fileIdx >= len(files) {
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

func (e *Engine) RemoveTask(taskID string, deleteFiles bool) error {
	e.mu.Lock()
	if entry, ok := e.btTasks[taskID]; ok {
		var filesToDelete []string
		if deleteFiles && entry.torrent.Info() != nil {
			for _, f := range entry.torrent.Files() {
				filesToDelete = append(filesToDelete, filepath.Join(e.downloadDir, f.Path()))
			}
		}
		entry.torrent.Drop()
		delete(e.btTasks, taskID)
		e.mu.Unlock()
		for _, p := range filesToDelete {
			_ = os.Remove(p)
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
	snap := TaskSnapshot{
		ID:               entry.id,
		Kind:             entry.kind,
		Name:             entry.displayName,
		MetadataSource:   entry.metadataSource,
		SavePath:         e.downloadDir,
		DownloadSpeed:    entry.downSpeed,
		UploadSpeed:      entry.upSpeed,
		ActivePeers:      st.ActivePeers,
		TotalPeers:       st.TotalPeers,
		ConnectedSeeders: st.ConnectedSeeders,
		TrackerCount:     entry.trackerCount,
		WebSeeds:         append([]string(nil), entry.webSeeds...),
		CreatedAt:        entry.createdAt.Unix(),
	}

	if t.Info() == nil {
		if snap.Name == "" {
			snap.Name = "magnet:" + entry.id[:12] + "..."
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
				Playable:       IsPlayableMedia(ht.Name),
				BrowserNative:  IsBrowserNativeMedia(ht.Name),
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
		list = append(list, persistedTask{
			ID:       entry.id,
			Kind:     entry.kind,
			URI:      entry.uri,
			WebSeeds: entry.webSeeds,
			Paused:   entry.paused,
		})
	}
	for _, ht := range e.httpTasks {
		ht.mu.RLock()
		paused := ht.status == "paused"
		ht.mu.RUnlock()
		list = append(list, persistedTask{
			ID:     ht.ID,
			Kind:   "http",
			URI:    ht.URL,
			Paused: paused,
		})
	}
	e.mu.RUnlock()

	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(e.stateFile(), data, 0o644)
}

func (e *Engine) restoreTasks() {
	data, err := os.ReadFile(e.stateFile())
	if err != nil {
		return
	}
	var list []persistedTask
	if err := json.Unmarshal(data, &list); err != nil {
		return
	}
	for _, item := range list {
		if item.Kind == "magnet" || item.Kind == "torrent" {
			snap, addErr := e.AddMagnet(e.ctx, item.URI, item.WebSeeds)
			if addErr == nil && snap != nil && item.Paused {
				_ = e.PauseTask(snap.ID)
			}
		} else if item.Kind == "http" && item.URI != "" {
			id := item.ID
			if id == "" {
				id = randomID()
			}
			ht, err := NewHTTPTask(id, item.URI, e.DownloadDir())
			if err != nil {
				continue
			}
			e.mu.Lock()
			e.httpTasks[id] = ht
			e.mu.Unlock()
			if item.Paused {
				ht.mu.Lock()
				ht.status = "paused"
				ht.mu.Unlock()
			} else {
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
