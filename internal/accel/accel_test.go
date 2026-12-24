package accel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func makeMetaInfoBytes(t *testing.T, name string) ([]byte, string) {
	t.Helper()
	info := metainfo.Info{
		Name:        name,
		PieceLength: 16384,
		Length:      1024,
		Pieces:      make([]byte, 20),
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	mi := metainfo.MetaInfo{InfoBytes: infoBytes}
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), strings.ToLower(mi.HashInfoBytes().HexString())
}

func TestMetadataStorePutGetAndMismatch(t *testing.T) {
	store, err := NewMetadataStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	rawA, hashA := makeMetaInfoBytes(t, "alpha.mp4")
	_, hashB := makeMetaInfoBytes(t, "beta.mp4")

	if store.Exists(hashA) {
		t.Fatalf("expected hashA not to exist yet")
	}

	// Mismatched hash must be rejected
	if err := store.Put(hashB, rawA); !errors.Is(err, ErrInfoHashMismatch) {
		t.Fatalf("expected ErrInfoHashMismatch, got %v", err)
	}

	// Valid put/get roundtrip
	if err := store.Put(hashA, rawA); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if !store.Exists(hashA) {
		t.Fatalf("expected hashA to exist after Put")
	}
	got, err := store.Get(hashA)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if !bytes.Equal(got, rawA) {
		t.Fatalf("stored bytes mismatch")
	}
}

func TestComputeFileHashAndCancel(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "sample.bin")
	payload := make([]byte, DefaultBlockSize+4096)
	for i := range payload {
		payload[i] = byte((i*13 + 7) & 0xff)
	}
	if err := os.WriteFile(p, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := ComputeFileHash(context.Background(), p, true)
	if err != nil {
		t.Fatalf("ComputeFileHash failed: %v", err)
	}
	wantSum := sha256.Sum256(payload)
	if res.SHA256 != hex.EncodeToString(wantSum[:]) {
		t.Fatalf("SHA256 mismatch: got %s", res.SHA256)
	}
	if res.Length != int64(len(payload)) || len(res.BlockHashes) != 2 {
		t.Fatalf("unexpected length/blocks: len=%d blocks=%d", res.Length, len(res.BlockHashes))
	}

	// Cancelled context must fail immediately
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ComputeFileHash(ctx, p, false); err == nil {
		t.Fatalf("expected error on cancelled context")
	}
}

func TestContentStoreAnnounceLookupAndLocalResolve(t *testing.T) {
	stateDir := t.TempDir()
	store, err := NewContentStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}

	dataFile := filepath.Join(t.TempDir(), "clip.mp4")
	payload := []byte("hello content-addressed webseed")
	if err := os.WriteFile(dataFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	shaHex := hex.EncodeToString(sum[:])
	ih := "0123456789abcdef0123456789abcdef01234567"

	if err := store.RegisterLocalFile(shaHex, dataFile, int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if err := store.Announce(ContentManifest{
		InfoHash: ih,
		Name:     "clip.mp4",
		Files: []ContentFileEntry{
			{Path: "clip.mp4", Length: int64(len(payload)), SHA256: shaHex},
		},
	}); err != nil {
		t.Fatal(err)
	}

	m, ok := store.LookupByInfoHash(ih, "http://relay.local:8787", "tok123")
	if !ok || len(m.Sources) != 1 {
		t.Fatalf("expected 1 synthesized local webseed source, got ok=%v sources=%+v", ok, m)
	}
	wantURL := "http://relay.local:8787/api/accel/content/" + shaHex + "?token=tok123"
	if m.Sources[0].URL != wantURL {
		t.Fatalf("unexpected webseed URL: got %q want %q", m.Sources[0].URL, wantURL)
	}

	// Reload from disk to verify persistence
	store2, err := NewContentStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if srcs, ok := store2.LookupBySHA256(shaHex, int64(len(payload)), "http://relay.local:8787", ""); !ok || len(srcs) != 1 {
		t.Fatalf("expected persisted sha256 lookup to succeed, got ok=%v len=%d", ok, len(srcs))
	}

	// Delete local file -> ResolveLocalFile must report unavailable
	_ = os.Remove(dataFile)
	if _, _, ok := store2.ResolveLocalFile(shaHex); ok {
		t.Fatalf("expected deleted local file to resolve as unavailable")
	}
}

func TestFeedSigningVerificationAntiReplayAndExpiry(t *testing.T) {
	auth, err := NewFeedAuthority(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	otherAuth, err := NewFeedAuthority(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	feed, err := auth.SignFeed("btih:0123456789abcdef0123456789abcdef01234567", "standard", []FeedResource{
		{Kind: "webseed", URL: "https://cdn.example.com/file.mp4", TTL: 300, Tier: "standard"},
	}, 5*time.Minute)
	if err != nil {
		t.Fatalf("SignFeed failed: %v", err)
	}

	now := feed.IssuedAt
	// Valid verification
	if err := VerifyFeed(feed, auth.PublicKey(), now, 0); err != nil {
		t.Fatalf("VerifyFeed failed on valid feed: %v", err)
	}
	// Replay check (same sequence)
	if err := VerifyFeed(feed, auth.PublicKey(), now, feed.Sequence); !errors.Is(err, ErrFeedReplay) {
		t.Fatalf("expected ErrFeedReplay, got %v", err)
	}
	// Expired feed check
	if err := VerifyFeed(feed, auth.PublicKey(), feed.ExpiresAt+1, 0); !errors.Is(err, ErrFeedExpired) {
		t.Fatalf("expected ErrFeedExpired, got %v", err)
	}
	// Wrong public key check
	if err := VerifyFeed(feed, otherAuth.PublicKey(), now, 0); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for wrong key, got %v", err)
	}
	// Tampered payload check
	tampered := *feed
	tampered.Resources = []FeedResource{{Kind: "webseed", URL: "https://evil.example.com/file.mp4", TTL: 300}}
	if err := VerifyFeed(&tampered, auth.PublicKey(), now, 0); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for tampered feed, got %v", err)
	}
}

func TestEntitlementIssueVerifyAndExpiry(t *testing.T) {
	auth, err := NewFeedAuthority(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	tok, claims, err := auth.IssueEntitlement("device-1", "priority", 2*time.Minute)
	if err != nil {
		t.Fatalf("IssueEntitlement failed: %v", err)
	}
	if claims.Tier != "priority" {
		t.Fatalf("expected priority tier, got %q", claims.Tier)
	}
	got, err := auth.VerifyEntitlement(tok, claims.Iat)
	if err != nil || got.Sub != "device-1" || got.Tier != "priority" {
		t.Fatalf("VerifyEntitlement failed: err=%v got=%+v", err, got)
	}
	if _, err := auth.VerifyEntitlement(tok, claims.Exp+1); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expected ErrTokenExpired, got %v", err)
	}
	if _, err := auth.VerifyEntitlement(tok+"x", claims.Iat); err == nil {
		t.Fatalf("expected tampered token to be rejected")
	}
}

func TestEdgePoolLatencyOrderingAndFailover(t *testing.T) {
	pool := NewEdgePool()
	sha := strings.Repeat("a", 64)

	_ = pool.Register(EdgeNode{ID: "edge-slow", BaseURL: "http://slow.local:8787", ContentHashes: []string{sha}, LatencyMs: 80, Tier: "standard"})
	_ = pool.Register(EdgeNode{ID: "edge-fast", BaseURL: "http://fast.local:8787", ContentHashes: []string{sha}, LatencyMs: 15, Tier: "standard"})
	_ = pool.Register(EdgeNode{ID: "edge-vip", BaseURL: "http://vip.local:8787", ContentHashes: []string{sha}, LatencyMs: 5, Tier: "priority"})

	stdNodes := pool.SelectNodesForContent(sha, false)
	if len(stdNodes) != 2 || stdNodes[0].ID != "edge-fast" || stdNodes[1].ID != "edge-slow" {
		t.Fatalf("unexpected standard node order: %+v", stdNodes)
	}

	priNodes := pool.SelectNodesForContent(sha, true)
	if len(priNodes) != 3 || priNodes[0].ID != "edge-vip" {
		t.Fatalf("unexpected priority node order: %+v", priNodes)
	}

	// Simulate edge-fast failure -> automatic failover to edge-slow
	pool.ReportFailure("edge-fast")
	afterFail := pool.SelectNodesForContent(sha, false)
	if len(afterFail) != 1 || afterFail[0].ID != "edge-slow" {
		t.Fatalf("expected failover to edge-slow, got %+v", afterFail)
	}
}
