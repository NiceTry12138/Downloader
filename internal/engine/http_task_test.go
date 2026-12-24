package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func makePayload(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte((i*31 + 17) & 0xff)
	}
	return b
}

func waitHTTPTaskStatus(t *testing.T, ht *HTTPTask, timeout time.Duration) (string, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ht.mu.RLock()
		st, errMsg := ht.status, ht.errMsg
		ht.mu.RUnlock()
		if st == "completed" || st == "error" || st == "paused" || st == "missing" {
			return st, errMsg
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("http task timed out waiting for terminal status")
	return "", ""
}

func waitHTTPTaskDone(t *testing.T, ht *HTTPTask) {
	t.Helper()
	st, errMsg := waitHTTPTaskStatus(t, ht, 10*time.Second)
	if st != "completed" {
		t.Fatalf("http task ended with status=%s err=%s", st, errMsg)
	}
}

func TestHTTPTaskSegmentedAnd200Fallback(t *testing.T) {
	payload := makePayload(5 * 1024 * 1024) // 5 MB (> 4 MB threshold)
	wantHash := sha256.Sum256(payload)

	// Case 1: Server properly honors Range with 206 Partial Content
	srv206 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "file206.bin", time.Unix(1, 0), bytes.NewReader(payload))
	}))
	defer srv206.Close()

	dir1 := t.TempDir()
	ht1, err := NewHTTPTask("task206", srv206.URL+"/file206.bin", dir1)
	if err != nil {
		t.Fatal(err)
	}
	ht1.Start(context.Background())
	waitHTTPTaskDone(t, ht1)
	if _, err := os.Stat(ht1.partPath()); !os.IsNotExist(err) {
		t.Fatalf("expected .part file to be removed after completion")
	}
	got1, err := os.ReadFile(ht1.SavePath)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(got1) != wantHash {
		t.Fatalf("206 segmented download hash mismatch (len=%d)", len(got1))
	}

	// Case 2: Misbehaving server advertises Accept-Ranges on HEAD, but ignores Range and returns 200 OK
	srv200 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(payload)
		}
	}))
	defer srv200.Close()

	dir2 := t.TempDir()
	ht2, err := NewHTTPTask("task200", srv200.URL+"/file200.bin", dir2)
	if err != nil {
		t.Fatal(err)
	}
	ht2.Start(context.Background())
	waitHTTPTaskDone(t, ht2)
	got2, err := os.ReadFile(ht2.SavePath)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(got2) != wantHash {
		t.Fatalf("200-ignore-Range fallback hash mismatch (len=%d, want=%d)", len(got2), len(payload))
	}
}

func TestHTTPTaskSingleStreamResume(t *testing.T) {
	payload := makePayload(256 * 1024) // 256 KB (single-stream path)
	wantHash := sha256.Sum256(payload)

	var sawRange bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			sawRange = true
		}
		http.ServeContent(w, r, "resume.bin", time.Unix(1, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	dir := t.TempDir()
	ht, err := NewHTTPTask("resume1", srv.URL+"/resume.bin", dir)
	if err != nil {
		t.Fatal(err)
	}
	// Pre-write first 100 KB to simulate an interrupted download before resume
	if err := os.WriteFile(ht.SavePath, payload[:100*1024], 0o644); err != nil {
		t.Fatal(err)
	}

	ht.Start(context.Background())
	waitHTTPTaskDone(t, ht)

	if !sawRange {
		t.Fatalf("expected Range header on resume")
	}
	got, err := os.ReadFile(ht.SavePath)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(got) != wantHash {
		t.Fatalf("resumed file hash mismatch (len=%d, want=%d): %s", len(got), len(payload), fmt.Sprint("corrupt"))
	}
}

func TestHTTPTaskWrongContentRange(t *testing.T) {
	payload := makePayload(5 * 1024 * 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		// Return 206 with bogus Content-Range start (always 0 regardless of requested offset)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-1023/%d", len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[:1024])
	}))
	defer srv.Close()

	ht, err := NewHTTPTask("badcr", srv.URL+"/badcr.bin", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ht.Start(context.Background())
	st, errMsg := waitHTTPTaskStatus(t, ht, 10*time.Second)
	if st != "error" || !strings.Contains(errMsg, "Content-Range") {
		t.Fatalf("expected error on mismatched Content-Range, got status=%s err=%q", st, errMsg)
	}
}

func TestHTTPTaskTruncated206(t *testing.T) {
	payload := makePayload(5 * 1024 * 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		// Parse requested start/end, advertise full Content-Range, but only write 1024 bytes and close.
		rng := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
		parts := strings.SplitN(rng, "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : start+1024])
	}))
	defer srv.Close()

	ht, err := NewHTTPTask("trunc", srv.URL+"/trunc.bin", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ht.Start(context.Background())
	st, _ := waitHTTPTaskStatus(t, ht, 10*time.Second)
	if st != "error" {
		t.Fatalf("expected truncated 206 download to fail, got status=%s", st)
	}
	if _, err := os.Stat(ht.SavePath); !os.IsNotExist(err) {
		t.Fatalf("incomplete file should not be finalized to SavePath")
	}
}

func TestHTTPTaskHeadRejectedFallbackToRangeProbe(t *testing.T) {
	payload := makePayload(5 * 1024 * 1024)
	wantHash := sha256.Sum256(payload)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		http.ServeContent(w, r, "nohead.bin", time.Unix(1, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	ht, err := NewHTTPTask("nohead", srv.URL+"/nohead.bin", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ht.Start(context.Background())
	waitHTTPTaskDone(t, ht)

	got, err := os.ReadFile(ht.SavePath)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(got) != wantHash {
		t.Fatalf("HEAD-rejected fallback download hash mismatch")
	}
}

func TestHTTPTaskSegmentedPauseResumeAndETagChange(t *testing.T) {
	payloadV1 := makePayload(5 * 1024 * 1024)
	payloadV2 := make([]byte, len(payloadV1))
	for i := range payloadV2 {
		payloadV2[i] = ^payloadV1[i]
	}

	var curVersion atomic.Int32
	curVersion.Store(1)
	var servedBytes atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ver := curVersion.Load()
		data := payloadV1
		etag := `"v1"`
		if ver == 2 {
			data = payloadV2
			etag = `"v2"`
		}
		w.Header().Set("ETag", etag)
		if r.Method == http.MethodGet && r.Header.Get("Range") != "bytes=0-0" {
			// Slow down slightly on first run so Pause catches it mid-flight
			if ver == 1 {
				time.Sleep(15 * time.Millisecond)
			}
			servedBytes.Add(1)
		}
		http.ServeContent(w, r, "etag.bin", time.Unix(1, 0), bytes.NewReader(data))
	}))
	defer srv.Close()

	dir := t.TempDir()
	stateDir := t.TempDir()
	ht, err := NewHTTPTaskWithState("etag1", srv.URL+"/etag.bin", dir, stateDir, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate an already partially downloaded v1 .part + state file, then change server ETag to v2.
	if err := os.WriteFile(ht.partPath(), payloadV1, 0o644); err != nil {
		t.Fatal(err)
	}
	ht.saveResumeState(httpResumeState{
		TotalSize: int64(len(payloadV1)),
		ETag:      `"v1"`,
		Segments: []httpSegmentState{
			{Start: 0, End: int64(len(payloadV1)) - 1, Cur: int64(len(payloadV1)) / 2},
		},
	})

	// Switch server to v2: resume must detect ETag mismatch and NOT splice v1 + v2!
	curVersion.Store(2)
	ht.Start(context.Background())
	waitHTTPTaskDone(t, ht)

	got, err := os.ReadFile(ht.SavePath)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(got) != sha256.Sum256(payloadV2) {
		t.Fatalf("ETag change should have restarted cleanly with v2 payload")
	}
}

func TestHTTPSanitizeAndPathSafety(t *testing.T) {
	dir := t.TempDir()
	cases := []string{
		"https://example.com/../secret.txt",
		"https://example.com/%2e%2e%2fescape.bin",
		"https://example.com/%5c..%5cwin.bin",
		"https://example.com/",
		"https://example.com/" + strings.Repeat("a", 250) + ".mp4",
	}
	for i, raw := range cases {
		ht, err := NewHTTPTask(fmt.Sprintf("safe%d", i), raw, dir)
		if err != nil {
			t.Fatalf("case %d (%s): unexpected error: %v", i, raw, err)
		}
		if !isPathWithinDir(dir, ht.SavePath) {
			t.Fatalf("case %d (%s): savePath %q escaped downloadDir %q", i, raw, ht.SavePath, dir)
		}
		if len(filepath.Base(ht.SavePath)) > httpMaxFilenameBytes {
			t.Fatalf("case %d: filename too long (%d bytes)", i, len(filepath.Base(ht.SavePath)))
		}
	}

	// Duplicate collision test: existing file on disk + reserved active path
	existing := filepath.Join(dir, "dup.bin")
	if err := os.WriteFile(existing, []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	ht1, err := NewHTTPTaskWithState("c1", "https://example.com/dup.bin", dir, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(ht1.SavePath) != "dup (1).bin" {
		t.Fatalf("expected dup (1).bin, got %q", filepath.Base(ht1.SavePath))
	}
	reserved := map[string]struct{}{ht1.SavePath: {}}
	ht2, err := NewHTTPTaskWithState("c2", "https://example.com/dup.bin", dir, "", reserved)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(ht2.SavePath) != "dup (2).bin" {
		t.Fatalf("expected dup (2).bin, got %q", filepath.Base(ht2.SavePath))
	}
}

func TestHTTPTask416OversizedPartRestartsCleanly(t *testing.T) {
	payload := makePayload(64 * 1024) // 64 KB
	wantHash := sha256.Sum256(payload)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "shrink.bin", time.Unix(1, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	dir := t.TempDir()
	ht, err := NewHTTPTask("shrink1", srv.URL+"/shrink.bin", dir)
	if err != nil {
		t.Fatal(err)
	}
	// Pre-write an oversized stale .part file (96 KB > 64 KB server file)
	if err := os.WriteFile(ht.partPath(), makePayload(96*1024), 0o644); err != nil {
		t.Fatal(err)
	}

	ht.Start(context.Background())
	waitHTTPTaskDone(t, ht)

	got, err := os.ReadFile(ht.SavePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(payload) || sha256.Sum256(got) != wantHash {
		t.Fatalf("oversized .part was not cleanly discarded: got len=%d want len=%d", len(got), len(payload))
	}
}

func TestHTTPValidatorsMatchStrict(t *testing.T) {
	if !validatorsMatch(`"v1"`, "Mon", `"v1"`, "Mon") {
		t.Fatalf("identical validators should match")
	}
	if validatorsMatch(`"v1"`, "", "", "") {
		t.Fatalf("missing current ETag when saved ETag exists must NOT match")
	}
	if validatorsMatch("", "", `"v1"`, "") {
		t.Fatalf("missing saved ETag when current ETag exists must NOT match")
	}
	if validatorsMatch("", "Mon", "", "") {
		t.Fatalf("missing current Last-Modified when saved exists must NOT match")
	}
}
