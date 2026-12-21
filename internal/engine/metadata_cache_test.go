package engine

import "testing"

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
