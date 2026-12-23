package engine

import (
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
)

// IsPlayableMedia returns true for video/audio extensions supported by native/HTML5 or external players.
func IsPlayableMedia(name string) bool {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp4", ".m4v", ".mov", ".webm", ".mkv", ".avi", ".flv", ".ts", ".m2ts", ".mp3", ".m4a", ".aac", ".flac", ".wav", ".ogg":
		return true
	default:
		return false
	}
}

// IsBrowserNativeMedia returns true for media formats playable directly inside macOS WKWebView <video>/<audio>.
func IsBrowserNativeMedia(name string) bool {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp4", ".m4v", ".mov", ".webm", ".mp3", ".m4a", ".aac", ".wav":
		return true
	default:
		return false
	}
}

func MediaContentType(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".mov":
		return "video/quicktime"
	case ".webm":
		return "video/webm"
	case ".mkv":
		return "video/x-matroska"
	case ".avi":
		return "video/x-msvideo"
	case ".ts", ".m2ts":
		return "video/mp2t"
	case ".flv":
		return "video/x-flv"
	case ".mp3":
		return "audio/mpeg"
	case ".m4a", ".aac":
		return "audio/mp4"
	case ".flac":
		return "audio/flac"
	case ".wav":
		return "audio/wav"
	case ".ogg":
		return "audio/ogg"
	default:
		return "application/octet-stream"
	}
}

// BoostMediaHeaderAndFooter prioritizes the head (~2%, min 2MB) and tail (~1%, min 1MB)
// of a media file so MP4 moov atoms and MKV Cues arrive immediately for instant playback
// (analogous to Xunlei's first_media_handler).
func BoostMediaHeaderAndFooter(t *torrent.Torrent, f *torrent.File) {
	if t == nil || f == nil || f.Length() <= 0 {
		return
	}
	info := t.Info()
	if info == nil || info.PieceLength <= 0 {
		return
	}
	pieceLen := info.PieceLength
	fileOffset := f.Offset()
	fileLen := f.Length()

	headBytes := fileLen / 50 // 2%
	if headBytes < 2*1024*1024 {
		headBytes = 2 * 1024 * 1024
	}
	if headBytes > 16*1024*1024 {
		headBytes = 16 * 1024 * 1024
	}
	if headBytes > fileLen {
		headBytes = fileLen
	}

	tailBytes := fileLen / 100 // 1%
	if tailBytes < 1*1024*1024 {
		tailBytes = 1 * 1024 * 1024
	}
	if tailBytes > 8*1024*1024 {
		tailBytes = 8 * 1024 * 1024
	}
	if tailBytes > fileLen {
		tailBytes = fileLen
	}

	numPieces := t.NumPieces()
	setRangePriority := func(startByte, endByte int64, prio torrent.PiecePriority) {
		if endByte <= startByte {
			return
		}
		firstPiece := int(startByte / pieceLen)
		lastPiece := int((endByte - 1) / pieceLen)
		if firstPiece < 0 {
			firstPiece = 0
		}
		if lastPiece >= numPieces {
			lastPiece = numPieces - 1
		}
		for i := firstPiece; i <= lastPiece; i++ {
			t.Piece(i).SetPriority(prio)
		}
	}

	// Head pieces (highest urgency for playback start)
	setRangePriority(fileOffset, fileOffset+headBytes, torrent.PiecePriorityHigh)
	// Tail pieces (MP4 moov at end / MKV cues)
	setRangePriority(fileOffset+fileLen-tailBytes, fileOffset+fileLen, torrent.PiecePriorityHigh)
}

// BoostMediaForActivePlayback elevates the immediate head (4 MB) and tail (8 MB)
// of the file to PiecePriorityNow so MP4 moov atoms and first frames complete first.
func BoostMediaForActivePlayback(t *torrent.Torrent, f *torrent.File) {
	if t == nil || f == nil || f.Length() <= 0 {
		return
	}
	info := t.Info()
	if info == nil || info.PieceLength <= 0 {
		return
	}
	pieceLen := info.PieceLength
	fileOffset := f.Offset()
	fileLen := f.Length()
	numPieces := t.NumPieces()

	setNow := func(startByte, endByte int64) {
		if endByte <= startByte {
			return
		}
		firstPiece := int(startByte / pieceLen)
		lastPiece := int((endByte - 1) / pieceLen)
		if firstPiece < 0 {
			firstPiece = 0
		}
		if lastPiece >= numPieces {
			lastPiece = numPieces - 1
		}
		for i := firstPiece; i <= lastPiece; i++ {
			t.Piece(i).SetPriority(torrent.PiecePriorityNow)
		}
	}

	head := int64(4 * 1024 * 1024)
	if head > fileLen {
		head = fileLen
	}
	tail := int64(8 * 1024 * 1024)
	if tail > fileLen {
		tail = fileLen
	}
	setNow(fileOffset, fileOffset+head)
	setNow(fileOffset+fileLen-tail, fileOffset+fileLen)
}

// parseRangeStart extracts the starting byte offset from an HTTP Range header (e.g. "bytes=1048576-").
func parseRangeStart(rangeHeader string) int64 {
	if !strings.HasPrefix(rangeHeader, "bytes=") {
		return 0
	}
	spec := strings.TrimPrefix(rangeHeader, "bytes=")
	if idx := strings.IndexByte(spec, ','); idx >= 0 {
		spec = spec[:idx]
	}
	parts := strings.SplitN(strings.TrimSpace(spec), "-", 2)
	if len(parts) < 1 || parts[0] == "" {
		return 0
	}
	n, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// BoostSeekRange immediately promotes pieces at the requested seek offset to PiecePriorityNow
// (first 12 MB) and PiecePriorityNext (next 16 MB) so scrubbing responds as fast as BT peers allow.
func BoostSeekRange(t *torrent.Torrent, f *torrent.File, startOffset int64) {
	if t == nil || f == nil || f.Length() <= 0 {
		return
	}
	info := t.Info()
	if info == nil || info.PieceLength <= 0 {
		return
	}
	pieceLen := info.PieceLength
	fileOffset := f.Offset()
	fileLen := f.Length()
	if startOffset < 0 || startOffset >= fileLen {
		return
	}
	numPieces := t.NumPieces()

	setPrio := func(startByte, endByte int64, prio torrent.PiecePriority) {
		if endByte > fileOffset+fileLen {
			endByte = fileOffset + fileLen
		}
		if endByte <= startByte {
			return
		}
		firstPiece := int(startByte / pieceLen)
		lastPiece := int((endByte - 1) / pieceLen)
		if firstPiece < 0 {
			firstPiece = 0
		}
		if lastPiece >= numPieces {
			lastPiece = numPieces - 1
		}
		for i := firstPiece; i <= lastPiece; i++ {
			t.Piece(i).SetPriority(prio)
		}
	}

	absStart := fileOffset + startOffset
	setPrio(absStart, absStart+12*1024*1024, torrent.PiecePriorityNow)
	setPrio(absStart+12*1024*1024, absStart+28*1024*1024, torrent.PiecePriorityNext)
}

// ServeTorrentFileStream serves a torrent file over HTTP with full Range / 206 Partial Content support
// so WKWebView <video>, QuickTime, IINA, or VLC can play and seek while downloading.
func ServeTorrentFileStream(w http.ResponseWriter, r *http.Request, t *torrent.Torrent, f *torrent.File) {
	f.Download()
	rangeStart := parseRangeStart(r.Header.Get("Range"))
	if rangeStart == 0 {
		// Initial open: prioritize head + tail (moov/cues)
		BoostMediaHeaderAndFooter(t, f)
		BoostMediaForActivePlayback(t, f)
	} else {
		// Mid-file seek: focus PiecePriorityNow directly on the seek position
		BoostSeekRange(t, f, rangeStart)
	}

	reader := f.NewReader()
	defer reader.Close()
	reader.SetResponsive()

	// Cancel blocked reads immediately if the player disconnects or seeks away.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-r.Context().Done():
			_ = reader.Close()
		case <-done:
		}
	}()

	// Dynamic readahead: 8 MB or 5% of file (capped at 16 MB)
	readahead := f.Length() / 20
	if readahead < 4*1024*1024 {
		readahead = 4 * 1024 * 1024
	}
	if readahead > 16*1024*1024 {
		readahead = 16 * 1024 * 1024
	}
	reader.SetReadahead(readahead)

	w.Header().Set("Content-Type", MediaContentType(f.DisplayPath()))
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "no-store")

	http.ServeContent(w, r, filepath.Base(f.DisplayPath()), time.Time{}, reader)
}
