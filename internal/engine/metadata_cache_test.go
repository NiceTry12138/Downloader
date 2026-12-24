package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func makeTestMetaInfo(t *testing.T, name string) (*metainfo.MetaInfo, string) {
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
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	return mi, strings.ToLower(mi.HashInfoBytes().HexString())
}

type fakeMetadataProvider struct {
	name string
	fn   func(ctx context.Context, infoHash string) (*metainfo.MetaInfo, error)
}

func (f *fakeMetadataProvider) Name() string { return f.name }
func (f *fakeMetadataProvider) Lookup(ctx context.Context, infoHash string) (*metainfo.MetaInfo, error) {
	return f.fn(ctx, infoHash)
}

func TestParseMagnetInfoHash(t *testing.T) {
	hexURI := "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Test+Video.mp4&tr=udp://tracker.opentrackr.org:1337/announce"
	h, trs, dn, err := ParseMagnetInfoHash(hexURI)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if h != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("unexpected hash: %s", h)
	}
	if dn != "Test Video.mp4" {
		t.Fatalf("unexpected displayName: %s", dn)
	}
	if len(trs) != 1 {
		t.Fatalf("expected 1 tracker, got %d", len(trs))
	}

	// Base32 32-char hash test
	b32URI := "magnet:?xt=urn:btih:AEBAGBAFAYDQQCIKBMGA2DQPCAIREEYU"
	h2, _, _, err := ParseMagnetInfoHash(b32URI)
	if err != nil {
		t.Fatalf("unexpected base32 error: %v", err)
	}
	if len(h2) != 40 {
		t.Fatalf("expected 40-char hex hash, got %q", h2)
	}
}

func TestPlayableMedia(t *testing.T) {
	if !IsPlayableMedia("movie.mp4") || !IsBrowserNativeMedia("movie.mp4") {
		t.Fatalf("expected mp4 to be playable and browser-native")
	}
	if !IsPlayableMedia("episode.mkv") || IsBrowserNativeMedia("episode.mkv") {
		t.Fatalf("expected mkv to be playable via external player only")
	}
	if IsPlayableMedia("archive.zip") {
		t.Fatalf("zip should not be playable")
	}
}

func TestMetadataResolverParallelTimeoutAndBadHash(t *testing.T) {
	goodMI, goodHash := makeTestMetaInfo(t, "good-video.mp4")
	badMI, _ := makeTestMetaInfo(t, "wrong-video.mp4")

	cache, err := NewMetadataCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Case 1: One provider hangs, one returns wrong infohash, one returns valid MetaInfo quickly.
	cache.SetProviders([]MetadataProvider{
		&fakeMetadataProvider{
			name: "hanging",
			fn: func(ctx context.Context, _ string) (*metainfo.MetaInfo, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		},
		&fakeMetadataProvider{
			name: "bad-hash",
			fn: func(_ context.Context, _ string) (*metainfo.MetaInfo, error) {
				return badMI, nil
			},
		},
		&fakeMetadataProvider{
			name: "fast-registry",
			fn: func(_ context.Context, _ string) (*metainfo.MetaInfo, error) {
				time.Sleep(20 * time.Millisecond)
				return goodMI, nil
			},
		},
	}, 2*time.Second)

	start := time.Now()
	gotMI, src, err := cache.LookupRemote(context.Background(), goodHash)
	elapsed := time.Since(start)
	if err != nil || gotMI == nil {
		t.Fatalf("expected fast-registry hit, got err=%v", err)
	}
	if src != "fast-registry" {
		t.Fatalf("expected source=fast-registry, got %q", src)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("hanging provider delayed resolution: %v", elapsed)
	}

	// Verify it was persisted to local cache
	localMI, localErr := cache.LoadLocal(goodHash)
	if localErr != nil || localMI == nil {
		t.Fatalf("expected resolved metadata to be saved locally: %v", localErr)
	}

	// Case 2: Only bad-hash and error providers -> must reject and fail cleanly
	cache2, err := NewMetadataCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cache2.SetProviders([]MetadataProvider{
		&fakeMetadataProvider{
			name: "bad-hash",
			fn: func(_ context.Context, _ string) (*metainfo.MetaInfo, error) {
				return badMI, nil
			},
		},
		&fakeMetadataProvider{
			name: "failing",
			fn: func(_ context.Context, _ string) (*metainfo.MetaInfo, error) {
				return nil, errors.New("upstream 500")
			},
		},
	}, 300*time.Millisecond)

	if _, _, err := cache2.LookupRemote(context.Background(), goodHash); err == nil {
		t.Fatalf("expected error when only bad-hash/failing providers exist")
	}

	// Case 3: All providers hang -> respects short timeout
	cache2.SetProviders([]MetadataProvider{
		&fakeMetadataProvider{
			name: "hanging",
			fn: func(ctx context.Context, _ string) (*metainfo.MetaInfo, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		},
	}, 150*time.Millisecond)

	tStart := time.Now()
	if _, _, err := cache2.LookupRemote(context.Background(), goodHash); err == nil {
		t.Fatalf("expected timeout error")
	}
	if time.Since(tStart) > 600*time.Millisecond {
		t.Fatalf("timeout took too long: %v", time.Since(tStart))
	}
}
