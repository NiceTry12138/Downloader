package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDynamicSourceDedupAndTTL(t *testing.T) {
	e := &Engine{
		btTasks: make(map[string]*btTaskEntry),
	}
	entry := &btTaskEntry{
		id:         "0123456789abcdef0123456789abcdef01234567",
		webSeedSet: make(map[string]struct{}),
		trackerSet: make(map[string]struct{}),
	}
	e.btTasks[entry.id] = entry

	// Duplicate manual + dynamic webseed should only be stored once
	n1 := e.addWebSeedsLocked(entry, []string{"https://mirror.example.com/a.mp4", "https://mirror.example.com/a.mp4"}, "manual", 0)
	if n1 != 1 {
		t.Fatalf("expected 1 unique webseed added, got %d", n1)
	}

	now := time.Now().Unix()
	n2, err := e.InjectDynamicSources(entry.id, []DynamicSource{
		{Kind: "webseed", URL: "https://mirror.example.com/a.mp4", Provider: "feed", ExpiresAt: now + 300}, // duplicate
		{Kind: "webseed", URL: "https://expired.example.com/b.mp4", Provider: "feed", ExpiresAt: now - 10}, // expired
		{Kind: "webseed", URL: "https://edge.example.com/c.mp4", Provider: "edge", ExpiresAt: now + 300},   // valid new
		{Kind: "tracker", URL: "udp://tracker.example.com:1337/announce", Provider: "feed"},
		{Kind: "tracker", URL: "udp://tracker.example.com:1337/announce", Provider: "manual"}, // duplicate
	})
	if err != nil {
		t.Fatalf("InjectDynamicSources error: %v", err)
	}
	if n2 != 2 {
		t.Fatalf("expected 2 new sources (1 edge webseed + 1 tracker), got %d", n2)
	}
	if len(entry.webSeeds) != 2 {
		t.Fatalf("expected 2 unique webseeds, got %d", len(entry.webSeeds))
	}
	if entry.trackerCount != 1 {
		t.Fatalf("expected deduplicated trackerCount=1, got %d", entry.trackerCount)
	}
}

func TestSettingsRestartSemantics(t *testing.T) {
	dlDir := t.TempDir()
	stateDir := t.TempDir()
	e := &Engine{
		downloadDir:       dlDir,
		activeDownloadDir: dlDir,
		stateDir:          stateDir,
		listenPort:        51413,
		activeListenPort:  51413,
	}

	// Hot-only changes (proxyUrl, relayUrl, relayToken) should NOT require restart
	res1, err := e.UpdateSettings(Settings{
		ProxyURL:    "http://127.0.0.1:7890",
		DownloadDir: dlDir,
		ListenPort:  51413,
		RelayURL:    "http://1.2.3.4:8787",
		RelayToken:  "tok",
	})
	if err != nil {
		t.Fatalf("UpdateSettings failed: %v", err)
	}
	if res1.RequiresRestart {
		t.Fatalf("expected RequiresRestart=false for hot-only changes, got fields=%v", res1.RestartFields)
	}

	// Changing listenPort and downloadDir should report RequiresRestart=true
	newDir := filepath.Join(t.TempDir(), "custom-dl")
	res2, err := e.UpdateSettings(Settings{
		ProxyURL:    "",
		DownloadDir: newDir,
		ListenPort:  55555,
	})
	if err != nil {
		t.Fatalf("UpdateSettings restart fields failed: %v", err)
	}
	if !res2.RequiresRestart || len(res2.RestartFields) != 2 {
		t.Fatalf("expected RequiresRestart=true with 2 fields, got %+v", res2)
	}
	// Runtime DownloadDir() must remain on activeDownloadDir until restart (no split-brain!)
	if e.DownloadDir() != dlDir {
		t.Fatalf("expected runtime DownloadDir()=%q before restart, got %q", dlDir, e.DownloadDir())
	}
	if e.GetSettings().DownloadDir != newDir {
		t.Fatalf("expected pending configured DownloadDir=%q, got %q", newDir, e.GetSettings().DownloadDir)
	}
}

func TestRemoveEmptyParentDirs(t *testing.T) {
	base := t.TempDir()
	nested := filepath.Join(base, "album", "disc1")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	filePath := filepath.Join(nested, "track.mp3")
	if err := os.WriteFile(filePath, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filePath); err != nil {
		t.Fatal(err)
	}
	removeEmptyParentDirs(base, filePath)

	if _, err := os.Stat(filepath.Join(base, "album")); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent directory 'album' to be removed")
	}
	if _, err := os.Stat(base); err != nil {
		t.Fatalf("base downloadDir must never be removed: %v", err)
	}
}

func TestHTTPTaskPersistAndRestore(t *testing.T) {
	dlDir := t.TempDir()
	stateDir := t.TempDir()

	// 1. Completed task whose file still exists
	okPath := filepath.Join(dlDir, "movie.mp4")
	if err := os.WriteFile(okPath, make([]byte, 2048), 0o644); err != nil {
		t.Fatal(err)
	}
	htOK, err := RestoreHTTPTask("id-ok", "https://example.com/movie.mp4", "movie.mp4", okPath, dlDir, stateDir, 2048, "completed", "")
	if err != nil {
		t.Fatal(err)
	}
	if htOK.status != "completed" || htOK.downloaded.Load() != 2048 {
		t.Fatalf("expected completed/2048, got status=%s downloaded=%d", htOK.status, htOK.downloaded.Load())
	}

	// 2. Completed task whose file was deleted -> status must be "missing" and not playable
	missingPath := filepath.Join(dlDir, "deleted.mp4")
	htMissing, err := RestoreHTTPTask("id-miss", "https://example.com/deleted.mp4", "deleted.mp4", missingPath, dlDir, stateDir, 4096, "completed", "")
	if err != nil {
		t.Fatal(err)
	}
	if htMissing.status != "missing" {
		t.Fatalf("expected status=missing for deleted file, got %q", htMissing.status)
	}
	e := &Engine{}
	snap := e.buildHTTPSnapshotLocked(htMissing)
	if len(snap.Files) != 1 || snap.Files[0].Playable {
		t.Fatalf("missing file must not be reported as playable")
	}

	// 3. Completed task whose SavePath is in an old downloadDir must be preserved after changing default downloadDir
	newDlDir := t.TempDir()
	htMovedDir, err := RestoreHTTPTask("id-olddir", "https://example.com/movie.mp4", "movie.mp4", okPath, newDlDir, stateDir, 2048, "completed", "")
	if err != nil {
		t.Fatal(err)
	}
	if htMovedDir.status != "completed" || htMovedDir.SavePath != okPath {
		t.Fatalf("expected old SavePath %q to remain completed after downloadDir change, got status=%s path=%q", okPath, htMovedDir.status, htMovedDir.SavePath)
	}
}
