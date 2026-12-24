package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NiceTry12138/Downloader/internal/accel"
	"github.com/NiceTry12138/Downloader/internal/engine"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func buildSingleFileTorrent(t *testing.T, filePath string) (*metainfo.MetaInfo, string) {
	t.Helper()
	info := metainfo.Info{
		PieceLength: 16 * 1024,
	}
	if err := info.BuildFromFilePath(filePath); err != nil {
		t.Fatalf("BuildFromFilePath failed: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info failed: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	return mi, strings.ToLower(mi.HashInfoBytes().HexString())
}

func TestOCP01AndOCP02DeadTorrentRevivalE2E(t *testing.T) {
	// 1. Start a Control Plane + Seedbox API server with token auth
	serverDownloadDir := t.TempDir()
	serverStateDir := t.TempDir()
	eng, err := engine.NewEngine(serverDownloadDir, serverStateDir, 0)
	if err != nil {
		t.Fatalf("NewEngine failed: %v", err)
	}
	defer eng.Close()

	srv := NewServer(eng)
	srv.SetAuthToken("ocp-secret")
	ts := httptest.NewServer(srv)
	defer ts.Close()
	srv.SetBaseURL(ts.URL)

	// 2. Create a 128 KiB test file on the Seedbox and build a real .torrent with SHA-1 piece hashes
	payload := make([]byte, 128*1024)
	for i := range payload {
		payload[i] = byte((i*29 + 11) & 0xff)
	}
	wantSHA := sha256.Sum256(payload)

	seedFile := filepath.Join(serverDownloadDir, "rare-movie.mp4")
	if err := os.WriteFile(seedFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	mi, infoHash := buildSingleFileTorrent(t, seedFile)

	// 3. Unauthorized access must be rejected with 401
	unauthClient := accel.NewClient(ts.URL, "wrong-token", 2*time.Second)
	if err := unauthClient.PublishMetadata(context.Background(), infoHash, mi); err == nil {
		t.Fatalf("expected 401 error for wrong token")
	}

	// 4. OCP-01: Publish metadata to Registry and verify lookup
	client := accel.NewClient(ts.URL, "ocp-secret", 3*time.Second)
	if err := client.PublishMetadata(context.Background(), infoHash, mi); err != nil {
		t.Fatalf("PublishMetadata failed: %v", err)
	}

	resolvedMI, err := client.Lookup(context.Background(), infoHash)
	if err != nil || resolvedMI == nil {
		t.Fatalf("Registry Lookup failed: %v", err)
	}
	if !strings.EqualFold(resolvedMI.HashInfoBytes().HexString(), infoHash) {
		t.Fatalf("resolved infohash mismatch")
	}

	// Verify /exists endpoint
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/accel/metadata/"+infoHash+"/exists", nil)
	req.Header.Set("Authorization", "Bearer ocp-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected /exists 200 OK, got err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// 5. OCP-02: Hash file, register on Seedbox ContentStore, and announce manifest
	hr, err := accel.ComputeFileHash(context.Background(), seedFile, false)
	if err != nil {
		t.Fatalf("ComputeFileHash failed: %v", err)
	}
	if err := eng.AccelContentStore().RegisterLocalFile(hr.SHA256, seedFile, hr.Length); err != nil {
		t.Fatalf("RegisterLocalFile failed: %v", err)
	}
	if err := client.AnnounceContent(context.Background(), accel.ContentManifest{
		InfoHash: infoHash,
		Name:     "rare-movie.mp4",
		Files: []accel.ContentFileEntry{
			{Path: "rare-movie.mp4", Length: hr.Length, SHA256: hr.SHA256},
		},
	}); err != nil {
		t.Fatalf("AnnounceContent failed: %v", err)
	}

	// Lookup manifest -> must return synthesized signed content-addressed WebSeed URL
	// and must NEVER leak the global management token ("ocp-secret").
	manifest, err := client.LookupByInfoHash(context.Background(), infoHash)
	if err != nil || len(manifest.Sources) == 0 {
		t.Fatalf("LookupByInfoHash failed: err=%v manifest=%+v", err, manifest)
	}
	webSeedURL := manifest.Sources[0].URL
	if strings.Contains(webSeedURL, "ocp-secret") {
		t.Fatalf("content WebSeed URL must NOT leak global authToken: %q", webSeedURL)
	}
	if !strings.Contains(webSeedURL, "sig=") || !strings.Contains(webSeedURL, "exp=") {
		t.Fatalf("expected short-lived signed content URL, got %q", webSeedURL)
	}

	// 6. Isolated BitTorrent client (NoDHT, DisableTrackers, zero peers!) revives the dead torrent
	//    purely from the OCP-01 Registry metadata + OCP-02 content-addressed WebSeed.
	clientDir := t.TempDir()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = clientDir
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableIPv6 = true
	cfg.ListenPort = 0

	btClient, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("isolated torrent.NewClient failed: %v", err)
	}
	defer btClient.Close()

	tor, err := btClient.AddTorrent(resolvedMI)
	if err != nil {
		t.Fatalf("AddTorrent failed: %v", err)
	}
	tor.AddWebSeeds([]string{webSeedURL})
	tor.DownloadAll()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if tor.BytesCompleted() >= tor.Length() && tor.Length() > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if tor.BytesCompleted() != tor.Length() {
		t.Fatalf("BT download via content-addressed WebSeed incomplete: %d/%d", tor.BytesCompleted(), tor.Length())
	}

	gotBytes, err := os.ReadFile(filepath.Join(clientDir, "rare-movie.mp4"))
	if err != nil {
		t.Fatalf("read downloaded file failed: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) || sha256.Sum256(gotBytes) != wantSHA {
		t.Fatalf("revived torrent file content mismatch!")
	}
}

func TestOCP03AndOCP04SignedFeedEntitlementAndEdgeFailoverE2E(t *testing.T) {
	eng, err := engine.NewEngine(t.TempDir(), t.TempDir(), 0)
	if err != nil {
		t.Fatalf("NewEngine failed: %v", err)
	}
	defer eng.Close()

	srv := NewServer(eng)
	srv.SetAuthToken("ctrl-token")
	srv.SetEdgeAdminToken("edge-admin-secret")
	srv.SetPrioritySubjects([]string{"vip-1"})
	ctrlTS := httptest.NewServer(srv)
	defer ctrlTS.Close()
	srv.SetBaseURL(ctrlTS.URL)

	// Start two mock Edge nodes with /api/health
	edgeA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	edgeB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer edgeB.Close()

	infoHash := "0123456789abcdef0123456789abcdef01234567"
	sha := strings.Repeat("b", 64)
	client := accel.NewClient(ctrlTS.URL, "ctrl-token", 3*time.Second)

	// Announce content manifest for infoHash -> sha
	if err := client.AnnounceContent(context.Background(), accel.ContentManifest{
		InfoHash: infoHash,
		Name:     "edge-test.mp4",
		Files:    []accel.ContentFileEntry{{Path: "edge-test.mp4", Length: 4096, SHA256: sha}},
	}); err != nil {
		t.Fatalf("AnnounceContent failed: %v", err)
	}

	// Registering an edge without X-Edge-Token must be rejected (403 Forbidden)
	if err := client.RegisterEdge(context.Background(), accel.EdgeNode{
		ID: "spoof-edge", BaseURL: edgeA.URL, ContentHashes: []string{sha}, Tier: "priority",
	}); err == nil {
		t.Fatalf("expected 403 error when registering edge without X-Edge-Token")
	}

	// Register edgeA (priority, with private health token) and edgeB (standard) using edge admin token
	if err := client.RegisterEdgeWithAdminToken(context.Background(), accel.EdgeNode{
		ID: "edge-a", BaseURL: edgeA.URL, Token: "edge-private-secret", ContentHashes: []string{sha}, Tier: "priority",
	}, "edge-admin-secret"); err != nil {
		t.Fatalf("RegisterEdge A failed: %v", err)
	}
	if err := client.RegisterEdgeWithAdminToken(context.Background(), accel.EdgeNode{
		ID: "edge-b", BaseURL: edgeB.URL, ContentHashes: []string{sha}, Tier: "standard",
	}, "edge-admin-secret"); err != nil {
		t.Fatalf("RegisterEdge B failed: %v", err)
	}

	// Probe health on both nodes
	if _, err := eng.AccelEdgePool().ProbeHealth(context.Background(), "edge-a"); err != nil {
		t.Fatalf("ProbeHealth edge-a failed: %v", err)
	}
	if _, err := eng.AccelEdgePool().ProbeHealth(context.Background(), "edge-b"); err != nil {
		t.Fatalf("ProbeHealth edge-b failed: %v", err)
	}

	// Fetch Ed25519 public key from Control Plane
	pubKey, err := client.FetchPublicKey(context.Background())
	if err != nil {
		t.Fatalf("FetchPublicKey failed: %v", err)
	}

	// 1. Standard entitlement (sub not in priority allowlist) -> must NOT receive priority edge-a
	stdTok, stdClaims, err := client.RefreshEntitlement(context.Background(), "mac-1")
	if err != nil || stdClaims.Tier != "standard" {
		t.Fatalf("RefreshEntitlement failed: err=%v claims=%+v", err, stdClaims)
	}
	feed1, err := client.FetchFeed(context.Background(), "btih:"+infoHash, stdTok, pubKey, 0)
	if err != nil {
		t.Fatalf("FetchFeed standard failed: %v", err)
	}
	if len(feed1.Resources) != 1 || !strings.HasPrefix(feed1.Resources[0].URL, edgeB.URL) {
		t.Fatalf("expected only standard edgeB, got %+v", feed1.Resources)
	}

	// 2. Priority entitlement obtained via real /api/accel/entitlement/refresh for authorized sub "vip-1"
	priTok, priClaims, err := client.RefreshEntitlement(context.Background(), "vip-1")
	if err != nil || priClaims.Tier != "priority" {
		t.Fatalf("RefreshEntitlement for vip-1 failed: err=%v claims=%+v", err, priClaims)
	}
	feed2, err := client.FetchFeed(context.Background(), "btih:"+infoHash, priTok, pubKey, feed1.Sequence)
	if err != nil {
		t.Fatalf("FetchFeed priority failed: %v", err)
	}
	if feed2.Sequence <= feed1.Sequence || len(feed2.Resources) != 2 {
		t.Fatalf("expected seq>%d and 2 edge resources, got seq=%d res=%+v", feed1.Sequence, feed2.Sequence, feed2.Resources)
	}
	for _, res := range feed2.Resources {
		if strings.Contains(res.URL, "edge-private-secret") || strings.Contains(res.URL, "ctrl-token") {
			t.Fatalf("Feed URL leaked private token: %q", res.URL)
		}
	}

	// 3. Simulate edgeA going down -> ProbeHealth marks unhealthy -> next Feed fails over to edgeB only
	edgeA.Close()
	if _, err := eng.AccelEdgePool().ProbeHealth(context.Background(), "edge-a"); err == nil {
		t.Fatalf("expected ProbeHealth to detect closed edge-a")
	}
	feed3, err := client.FetchFeed(context.Background(), "btih:"+infoHash, priTok, pubKey, feed2.Sequence)
	if err != nil {
		t.Fatalf("FetchFeed after failover failed: %v", err)
	}
	if len(feed3.Resources) != 1 || !strings.HasPrefix(feed3.Resources[0].URL, edgeB.URL) {
		t.Fatalf("expected failover to edgeB only, got %+v", feed3.Resources)
	}
}
