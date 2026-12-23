package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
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

func waitHTTPTaskDone(t *testing.T, ht *HTTPTask) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ht.mu.RLock()
		st, errMsg := ht.status, ht.errMsg
		ht.mu.RUnlock()
		if st == "completed" {
			return
		}
		if st == "error" {
			t.Fatalf("http task failed: %s", errMsg)
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("http task timed out")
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
