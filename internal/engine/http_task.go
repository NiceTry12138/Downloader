package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var errRangeIgnored = errors.New("server ignored Range header and returned non-206")

const (
	httpSegmentThreshold = 4 * 1024 * 1024
	httpSegmentWorkers   = 8
	httpMaxSegRetries    = 3
	httpStateFlushBytes  = 1024 * 1024
	httpStateFlushPeriod = time.Second
	httpMaxFilenameBytes = 180
)

type httpSegmentState struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
	Cur   int64 `json:"cur"`
}

type httpResumeState struct {
	ID           string             `json:"id,omitempty"`
	URL          string             `json:"url,omitempty"`
	Name         string             `json:"name,omitempty"`
	SavePath     string             `json:"savePath,omitempty"`
	TotalSize    int64              `json:"totalSize"`
	ETag         string             `json:"etag,omitempty"`
	LastModified string             `json:"lastModified,omitempty"`
	SingleOffset int64              `json:"singleOffset,omitempty"`
	Segments     []httpSegmentState `json:"segments,omitempty"`
}

type httpProbeResult struct {
	contentLen   int64
	acceptRanges bool
	etag         string
	lastModified string
}

// HTTPTask implements a resumable, multi-connection segmented HTTP/HTTPS downloader
// with strict HTTP 206 & Content-Range verification, ETag/Last-Modified validation,
// atomic .part temporary files, real-time speed telemetry, and progressive file playback.
type HTTPTask struct {
	ID        string
	URL       string
	Name      string
	SavePath  string
	StateDir  string
	CreatedAt time.Time

	mu           sync.RWMutex
	status       string // downloading, paused, completed, error, missing
	errMsg       string
	totalSize    int64
	downloaded   atomic.Int64
	speed        int64
	connections  int
	rangeOK      bool
	etag         string
	lastModified string

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewHTTPTask creates an HTTP download task storing resume state next to the download file.
func NewHTTPTask(id, rawURL, downloadDir string) (*HTTPTask, error) {
	return NewHTTPTaskWithState(id, rawURL, downloadDir, "", nil)
}

// NewHTTPTaskWithState creates an HTTP download task with safe filename sanitization,
// collision resolution against disk and reserved paths, and optional centralized stateDir.
func NewHTTPTaskWithState(id, rawURL, downloadDir, stateDir string, reserved map[string]struct{}) (*HTTPTask, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("invalid HTTP/HTTPS URL")
	}
	name := sanitizeHTTPFilename(u, id)
	finalName, finalPath, err := resolveUniqueSavePath(downloadDir, name, reserved)
	if err != nil {
		return nil, err
	}
	return &HTTPTask{
		ID:        id,
		URL:       strings.TrimSpace(rawURL),
		Name:      finalName,
		SavePath:  finalPath,
		StateDir:  stateDir,
		CreatedAt: time.Now(),
		status:    "downloading",
	}, nil
}

// RestoreHTTPTask reconstructs a persisted HTTP task without renaming its existing SavePath,
// validating that SavePath remains within downloadDir and loading any saved progress.
func RestoreHTTPTask(id, rawURL, name, savePath, downloadDir, stateDir string, totalSize int64, status, errMsg string) (*HTTPTask, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("invalid HTTP/HTTPS URL")
	}
	safeName := strings.TrimSpace(name)
	if safeName == "" {
		safeName = sanitizeHTTPFilename(u, id)
	}
	absDir, err := filepath.Abs(downloadDir)
	if err != nil {
		return nil, err
	}
	targetPath := strings.TrimSpace(savePath)
	if targetPath != "" && filepath.IsAbs(targetPath) {
		// Preserve persisted absolute savePath so changing default downloadDir
		// does not break or lose previously completed/paused HTTP tasks on restart.
		targetPath = filepath.Clean(targetPath)
	} else {
		targetPath = filepath.Join(absDir, sanitizeHTTPFilename(u, id))
	}

	ht := &HTTPTask{
		ID:        id,
		URL:       strings.TrimSpace(rawURL),
		Name:      safeName,
		SavePath:  targetPath,
		StateDir:  stateDir,
		CreatedAt: time.Now(),
		totalSize: totalSize,
		status:    status,
		errMsg:    errMsg,
	}

	// Restore progress telemetry from saved state or disk
	if status == "completed" {
		if fi, statErr := os.Stat(ht.SavePath); statErr == nil {
			ht.downloaded.Store(fi.Size())
			if ht.totalSize <= 0 {
				ht.totalSize = fi.Size()
			}
		} else {
			ht.status = "missing"
			ht.errMsg = "本地文件不存在"
			ht.downloaded.Store(0)
		}
	} else if rs, ok := ht.readResumeState(); ok {
		if rs.TotalSize > 0 && ht.totalSize <= 0 {
			ht.totalSize = rs.TotalSize
		}
		var done int64
		if len(rs.Segments) > 0 {
			for _, sg := range rs.Segments {
				if sg.Cur > sg.Start {
					done += sg.Cur - sg.Start
				}
			}
		} else if rs.SingleOffset > 0 {
			done = rs.SingleOffset
		}
		ht.downloaded.Store(done)
	} else if fi, statErr := os.Stat(ht.partPath()); statErr == nil {
		ht.downloaded.Store(fi.Size())
	}

	return ht, nil
}

// sanitizeHTTPFilename extracts a safe, single-segment filename from a URL,
// stripping path traversal attempts, separators, and control characters.
func sanitizeHTTPFilename(u *url.URL, fallbackID string) string {
	rawPath := u.Path
	if unesc, err := url.PathUnescape(rawPath); err == nil {
		rawPath = unesc
	}
	// Normalize backslashes so encoded Windows-style traversal is caught as well.
	rawPath = strings.ReplaceAll(rawPath, "\\", "/")
	name := path.Base(rawPath)

	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		if r < 0x20 || r == 0x7f || r == '/' || r == '\\' {
			continue
		}
		b.WriteRune(r)
	}
	cleaned := strings.TrimSpace(b.String())
	if cleaned == "" || cleaned == "." || cleaned == ".." {
		return fmt.Sprintf("download-%s.bin", fallbackID[:minInt(8, len(fallbackID))])
	}
	if len(cleaned) > httpMaxFilenameBytes {
		ext := path.Ext(cleaned)
		if len(ext) > 20 || len(ext) >= httpMaxFilenameBytes {
			ext = ""
		}
		limit := httpMaxFilenameBytes - len(ext)
		cleaned = truncateUTF8(cleaned, limit) + ext
	}
	return cleaned
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	out := s[:maxBytes]
	for len(out) > 0 && (out[len(out)-1]&0xC0) == 0x80 {
		out = out[:len(out)-1]
	}
	if len(out) > 0 && (out[len(out)-1]&0x80) != 0 {
		// Drop potentially incomplete multi-byte rune starter
		out = out[:len(out)-1]
	}
	return out
}

func isPathWithinDir(baseDir, targetPath string) bool {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return false
	}
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(absBase, absTarget)
	if err != nil {
		return false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

func resolveUniqueSavePath(downloadDir, name string, reserved map[string]struct{}) (string, string, error) {
	absDir, err := filepath.Abs(downloadDir)
	if err != nil {
		return "", "", fmt.Errorf("invalid download dir: %w", err)
	}
	isTaken := func(candidate string) bool {
		if reserved != nil {
			if _, ok := reserved[candidate]; ok {
				return true
			}
		}
		if _, err := os.Stat(candidate); err == nil {
			return true
		}
		if _, err := os.Stat(candidate + ".part"); err == nil {
			return true
		}
		return false
	}

	candidate := filepath.Join(absDir, name)
	if !isPathWithinDir(absDir, candidate) {
		return "", "", fmt.Errorf("save path escapes download directory")
	}
	if !isTaken(candidate) {
		return name, candidate, nil
	}

	ext := filepath.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	for i := 1; i <= 10000; i++ {
		altName := fmt.Sprintf("%s (%d)%s", stem, i, ext)
		altPath := filepath.Join(absDir, altName)
		if !isPathWithinDir(absDir, altPath) {
			continue
		}
		if !isTaken(altPath) {
			return altName, altPath, nil
		}
	}
	return "", "", fmt.Errorf("could not allocate unique filename for %q", name)
}

func (h *HTTPTask) partPath() string {
	return h.SavePath + ".part"
}

func (h *HTTPTask) resumeStatePath() string {
	if h.StateDir != "" {
		return filepath.Join(h.StateDir, "http", h.ID+".json")
	}
	return h.SavePath + ".dlstate.json"
}

func (h *HTTPTask) Start(parentCtx context.Context) {
	h.mu.Lock()
	if h.cancel != nil || h.status == "completed" {
		h.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parentCtx)
	h.cancel = cancel
	h.status = "downloading"
	h.errMsg = ""
	h.mu.Unlock()

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		h.run(ctx)
	}()
}

func (h *HTTPTask) Pause() {
	h.mu.Lock()
	cancel := h.cancel
	h.cancel = nil
	if h.status == "downloading" {
		h.status = "paused"
	}
	h.speed = 0
	h.connections = 0
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	h.wg.Wait()
}

func (h *HTTPTask) StopAndClean(deleteFile bool) {
	h.Pause()
	_ = os.Remove(h.resumeStatePath())
	_ = os.Remove(h.partPath())
	if deleteFile && h.SavePath != "" {
		_ = os.Remove(h.SavePath)
	}
}

func (h *HTTPTask) probe(ctx context.Context, client *http.Client) httpProbeResult {
	res := httpProbeResult{contentLen: -1}

	headReq, err := http.NewRequestWithContext(ctx, http.MethodHead, h.URL, nil)
	if err == nil {
		headReq.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
		if headResp, doErr := client.Do(headReq); doErr == nil {
			_ = headResp.Body.Close()
			if headResp.StatusCode >= 200 && headResp.StatusCode < 300 {
				if cl := headResp.Header.Get("Content-Length"); cl != "" {
					if n, parseErr := strconv.ParseInt(cl, 10, 64); parseErr == nil && n > 0 {
						res.contentLen = n
					}
				}
				if strings.Contains(strings.ToLower(headResp.Header.Get("Accept-Ranges")), "bytes") {
					res.acceptRanges = true
				}
				res.etag = strings.TrimSpace(headResp.Header.Get("ETag"))
				res.lastModified = strings.TrimSpace(headResp.Header.Get("Last-Modified"))
			}
		}
	}

	// Fallback probe: if HEAD failed or didn't report size/Range support, try GET Range: bytes=0-0.
	if res.contentLen <= 0 || !res.acceptRanges {
		getReq, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, h.URL, nil)
		if reqErr == nil {
			getReq.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
			getReq.Header.Set("Range", "bytes=0-0")
			if getResp, doErr := client.Do(getReq); doErr == nil {
				_ = getResp.Body.Close()
				if getResp.StatusCode == http.StatusPartialContent {
					if crStart, _, crTotal, ok := parseContentRange(getResp.Header.Get("Content-Range")); ok && crStart == 0 && crTotal > 0 {
						res.contentLen = crTotal
						res.acceptRanges = true
					}
					if res.etag == "" {
						res.etag = strings.TrimSpace(getResp.Header.Get("ETag"))
					}
					if res.lastModified == "" {
						res.lastModified = strings.TrimSpace(getResp.Header.Get("Last-Modified"))
					}
				} else if getResp.StatusCode == http.StatusOK {
					// Server ignored Range: bytes=0-0
					res.acceptRanges = false
					if res.contentLen <= 0 && getResp.ContentLength > 0 {
						res.contentLen = getResp.ContentLength
					}
					if res.etag == "" {
						res.etag = strings.TrimSpace(getResp.Header.Get("ETag"))
					}
					if res.lastModified == "" {
						res.lastModified = strings.TrimSpace(getResp.Header.Get("Last-Modified"))
					}
				}
			}
		}
	}

	return res
}

// parseContentRange parses an HTTP Content-Range header of the form "bytes start-end/total" or "bytes start-end/*".
func parseContentRange(header string) (start, end, total int64, ok bool) {
	header = strings.TrimSpace(header)
	if !strings.HasPrefix(strings.ToLower(header), "bytes ") {
		return 0, 0, 0, false
	}
	spec := strings.TrimSpace(header[6:])
	slashIdx := strings.IndexByte(spec, '/')
	if slashIdx < 0 {
		return 0, 0, 0, false
	}
	rangePart := strings.TrimSpace(spec[:slashIdx])
	totalPart := strings.TrimSpace(spec[slashIdx+1:])

	dashIdx := strings.IndexByte(rangePart, '-')
	if dashIdx < 0 {
		return 0, 0, 0, false
	}
	s, err1 := strconv.ParseInt(strings.TrimSpace(rangePart[:dashIdx]), 10, 64)
	e, err2 := strconv.ParseInt(strings.TrimSpace(rangePart[dashIdx+1:]), 10, 64)
	if err1 != nil || err2 != nil || s < 0 || e < s {
		return 0, 0, 0, false
	}

	var tot int64 = -1
	if totalPart != "*" {
		t, err3 := strconv.ParseInt(totalPart, 10, 64)
		if err3 != nil || t <= 0 || e >= t {
			return 0, 0, 0, false
		}
		tot = t
	}
	return s, e, tot, true
}

// parseUnsatisfiedContentRange parses an HTTP 416 Content-Range header of the form "bytes */total".
func parseUnsatisfiedContentRange(header string) (int64, bool) {
	header = strings.TrimSpace(header)
	if !strings.HasPrefix(strings.ToLower(header), "bytes ") {
		return 0, false
	}
	spec := strings.TrimSpace(header[6:])
	if !strings.HasPrefix(spec, "*/") {
		return 0, false
	}
	tot, err := strconv.ParseInt(strings.TrimSpace(spec[2:]), 10, 64)
	if err != nil || tot <= 0 {
		return 0, false
	}
	return tot, true
}

func validatorsMatch(savedETag, savedLM, curETag, curLM string) bool {
	// If either side has an ETag, both must present the exact same ETag.
	if savedETag != "" || curETag != "" {
		if savedETag != curETag {
			return false
		}
	}
	// If either side has a Last-Modified, both must present the exact same Last-Modified.
	if savedLM != "" || curLM != "" {
		if savedLM != curLM {
			return false
		}
	}
	return true
}

func (h *HTTPTask) run(ctx context.Context) {
	client := &http.Client{Timeout: 0}
	pr := h.probe(ctx, client)
	if ctx.Err() != nil {
		return
	}

	h.mu.Lock()
	if pr.contentLen > 0 {
		h.totalSize = pr.contentLen
	}
	h.rangeOK = pr.acceptRanges
	h.etag = pr.etag
	h.lastModified = pr.lastModified
	h.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(h.SavePath), 0o755); err != nil {
		h.setError(err)
		return
	}

	// If final file already exists with exact full size and no in-progress resume state, mark completed.
	if pr.contentLen > 0 {
		if _, stateErr := os.Stat(h.resumeStatePath()); os.IsNotExist(stateErr) {
			if _, partErr := os.Stat(h.partPath()); os.IsNotExist(partErr) {
				if fi, statErr := os.Stat(h.SavePath); statErr == nil && fi.Size() == pr.contentLen {
					h.downloaded.Store(pr.contentLen)
					h.markCompleted()
					return
				}
			}
		}
	}

	// Multi-connection segmented download with strict HTTP 206 & Content-Range verification
	if pr.acceptRanges && pr.contentLen >= httpSegmentThreshold {
		err := h.runSegmented(ctx, client, pr, httpSegmentWorkers)
		if errors.Is(err, errRangeIgnored) {
			// Server advertised Accept-Ranges but returned 200 OK ignoring Range:
			// safely fall back to single-stream download from offset 0.
			_ = os.Remove(h.resumeStatePath())
			_ = os.Remove(h.partPath())
			h.runSingle(ctx, client, false, pr)
		}
		return
	}
	h.runSingle(ctx, client, pr.acceptRanges, pr)
}

func (h *HTTPTask) readResumeState() (*httpResumeState, bool) {
	data, err := os.ReadFile(h.resumeStatePath())
	if err != nil {
		return nil, false
	}
	var rs httpResumeState
	if err := json.Unmarshal(data, &rs); err != nil {
		return nil, false
	}
	return &rs, true
}

func (h *HTTPTask) loadSegmentState(pr httpProbeResult, workers int) ([]httpSegmentState, bool) {
	if rs, ok := h.readResumeState(); ok && rs.TotalSize == pr.contentLen && len(rs.Segments) > 0 {
		if validatorsMatch(rs.ETag, rs.LastModified, pr.etag, pr.lastModified) {
			if fi, statErr := os.Stat(h.partPath()); statErr == nil && fi.Size() == pr.contentLen {
				return rs.Segments, true
			}
		} else {
			// Remote resource changed; discard stale .part and state.
			_ = os.Remove(h.partPath())
			_ = os.Remove(h.resumeStatePath())
		}
	}

	segSize := pr.contentLen / int64(workers)
	segs := make([]httpSegmentState, workers)
	for i := 0; i < workers; i++ {
		start := int64(i) * segSize
		end := start + segSize - 1
		if i == workers-1 {
			end = pr.contentLen - 1
		}
		segs[i] = httpSegmentState{Start: start, End: end, Cur: start}
	}
	return segs, false
}

func (h *HTTPTask) saveResumeState(rs httpResumeState) {
	p := h.resumeStatePath()
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	rs.ID = h.ID
	rs.URL = h.URL
	rs.Name = h.Name
	rs.SavePath = h.SavePath
	data, err := json.Marshal(rs)
	if err != nil {
		return
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, p)
}

func (h *HTTPTask) runSegmented(ctx context.Context, client *http.Client, pr httpProbeResult, workers int) error {
	total := pr.contentLen
	segs, resumed := h.loadSegmentState(pr, workers)

	f, err := os.OpenFile(h.partPath(), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		h.setError(err)
		return err
	}
	fileClosed := false
	closeFile := func() error {
		if fileClosed {
			return nil
		}
		fileClosed = true
		return f.Close()
	}
	defer func() { _ = closeFile() }()

	if !resumed {
		if err := f.Truncate(total); err != nil {
			h.setError(err)
			return err
		}
	}

	var initialDone int64
	for _, sg := range segs {
		if sg.Cur > sg.Start {
			initialDone += sg.Cur - sg.Start
		}
	}
	h.downloaded.Store(initialDone)

	h.mu.Lock()
	h.connections = len(segs)
	h.mu.Unlock()

	segCtx, cancelSegs := context.WithCancel(ctx)
	defer cancelSegs()

	var segMu sync.Mutex
	var lastFlushTime = time.Now()
	var lastFlushBytes = initialDone
	maybeFlushLocked := func() {
		now := time.Now()
		curDone := h.downloaded.Load()
		if now.Sub(lastFlushTime) >= httpStateFlushPeriod || curDone-lastFlushBytes >= httpStateFlushBytes {
			cp := append([]httpSegmentState(nil), segs...)
			lastFlushTime = now
			lastFlushBytes = curDone
			h.saveResumeState(httpResumeState{
				TotalSize:    total,
				ETag:         pr.etag,
				LastModified: pr.lastModified,
				Segments:     cp,
			})
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(segs))

	for idx := range segs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			retries := 0
			for {
				segMu.Lock()
				cur := segs[i].Cur
				end := segs[i].End
				segMu.Unlock()
				if cur > end {
					return // segment already completed
				}
				if segCtx.Err() != nil {
					return
				}

				req, reqErr := http.NewRequestWithContext(segCtx, http.MethodGet, h.URL, nil)
				if reqErr != nil {
					errCh <- reqErr
					return
				}
				req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", cur, end))
				resp, doErr := client.Do(req)
				if doErr != nil {
					errCh <- doErr
					return
				}

				// Strict 206 Partial Content check: if server ignores Range and returns 200,
				// abort all workers immediately to prevent corrupting offsets and fall back to single-stream.
				if resp.StatusCode != http.StatusPartialContent {
					_ = resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						cancelSegs()
						errCh <- errRangeIgnored
						return
					}
					errCh <- fmt.Errorf("HTTP %d", resp.StatusCode)
					return
				}

				// Strict Content-Range check: verify start offset and total size match request.
				crStart, _, crTotal, crOK := parseContentRange(resp.Header.Get("Content-Range"))
				if !crOK || crStart != cur || (crTotal > 0 && crTotal != total) {
					_ = resp.Body.Close()
					cancelSegs()
					errCh <- fmt.Errorf("invalid Content-Range %q for requested start %d", resp.Header.Get("Content-Range"), cur)
					return
				}

				expected := end - cur + 1
				limited := io.LimitReader(resp.Body, expected)
				buf := make([]byte, 64*1024)
				offset := cur
				var readErr error
				for {
					n, rErr := limited.Read(buf)
					if n > 0 {
						if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
							_ = resp.Body.Close()
							errCh <- wErr
							return
						}
						offset += int64(n)
						h.downloaded.Add(int64(n))
						segMu.Lock()
						segs[i].Cur = offset
						maybeFlushLocked()
						segMu.Unlock()
					}
					if rErr != nil {
						readErr = rErr
						break
					}
				}
				_ = resp.Body.Close()

				if readErr == io.EOF {
					if offset > end {
						return // segment fully downloaded
					}
					// Short read before segment end: retry remaining range up to httpMaxSegRetries
					retries++
					if retries > httpMaxSegRetries {
						errCh <- fmt.Errorf("segment %d truncated (%d/%d)", i, offset-cur, expected)
						return
					}
					continue
				}
				errCh <- readErr
				return
			}
		}(idx)
	}

	wg.Wait()
	close(errCh)

	// Always persist segment progress when paused or interrupted
	if ctx.Err() != nil {
		segMu.Lock()
		h.saveResumeState(httpResumeState{
			TotalSize:    total,
			ETag:         pr.etag,
			LastModified: pr.lastModified,
			Segments:     append([]httpSegmentState(nil), segs...),
		})
		segMu.Unlock()
		return ctx.Err()
	}

	var firstErr error
	var fallbackErr error
	for e := range errCh {
		if errors.Is(e, errRangeIgnored) {
			return errRangeIgnored
		}
		if e == nil {
			continue
		}
		if errors.Is(e, context.Canceled) {
			if fallbackErr == nil {
				fallbackErr = e
			}
			continue
		}
		if firstErr == nil {
			firstErr = e
		}
	}
	if firstErr == nil {
		firstErr = fallbackErr
	}
	if firstErr != nil {
		segMu.Lock()
		h.saveResumeState(httpResumeState{
			TotalSize:    total,
			ETag:         pr.etag,
			LastModified: pr.lastModified,
			Segments:     append([]httpSegmentState(nil), segs...),
		})
		segMu.Unlock()
		h.setError(firstErr)
		return firstErr
	}

	// Verify all segments are complete before finalizing
	for i, sg := range segs {
		if sg.Cur <= sg.End {
			err := fmt.Errorf("segment %d incomplete (%d/%d)", i, sg.Cur-sg.Start, sg.End-sg.Start+1)
			h.saveResumeState(httpResumeState{
				TotalSize:    total,
				ETag:         pr.etag,
				LastModified: pr.lastModified,
				Segments:     append([]httpSegmentState(nil), segs...),
			})
			h.setError(err)
			return err
		}
	}

	if err := closeFile(); err != nil {
		h.setError(err)
		return err
	}
	if fi, statErr := os.Stat(h.partPath()); statErr != nil || fi.Size() != total {
		err := fmt.Errorf("final file size mismatch")
		h.setError(err)
		return err
	}
	if err := os.Rename(h.partPath(), h.SavePath); err != nil {
		h.setError(err)
		return err
	}
	_ = os.Remove(h.resumeStatePath())
	h.markCompleted()
	return nil
}

func (h *HTTPTask) runSingle(ctx context.Context, client *http.Client, allowResume bool, pr httpProbeResult) {
	var existing int64
	if allowResume {
		if rs, ok := h.readResumeState(); ok {
			sizeOK := rs.TotalSize <= 0 || pr.contentLen <= 0 || rs.TotalSize == pr.contentLen
			if sizeOK && validatorsMatch(rs.ETag, rs.LastModified, pr.etag, pr.lastModified) {
				if fi, err := os.Stat(h.partPath()); err == nil && fi.Size() > 0 && (pr.contentLen <= 0 || fi.Size() <= pr.contentLen) {
					existing = fi.Size()
				}
			} else {
				_ = os.Remove(h.partPath())
				_ = os.Remove(h.resumeStatePath())
			}
		} else if fi, err := os.Stat(h.partPath()); err == nil && fi.Size() > 0 && (pr.contentLen <= 0 || fi.Size() <= pr.contentLen) {
			existing = fi.Size()
		} else if fi, err := os.Stat(h.SavePath); err == nil && fi.Size() > 0 && (pr.contentLen <= 0 || fi.Size() < pr.contentLen) {
			// Legacy/pre-existing partial file: move to .part so atomic finalize works cleanly
			if renErr := os.Rename(h.SavePath, h.partPath()); renErr == nil {
				existing = fi.Size()
			}
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL, nil)
	if err != nil {
		h.setError(err)
		return
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
	if existing > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", existing))
	}

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			h.setError(err)
		}
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && existing > 0 {
		crTotal, crOK := parseUnsatisfiedContentRange(resp.Header.Get("Content-Range"))
		// Only mark completed on 416 if the server explicitly confirms total == existing
		// and it matches our probe size (never finalize an oversized/stale .part file).
		if crOK && existing == crTotal && (pr.contentLen <= 0 || existing == pr.contentLen) {
			if fi, statErr := os.Stat(h.partPath()); statErr == nil && fi.Size() == crTotal {
				if err := os.Rename(h.partPath(), h.SavePath); err == nil {
					_ = os.Remove(h.resumeStatePath())
					h.downloaded.Store(existing)
					h.markCompleted()
					return
				}
			}
		}
		// Stale or oversized .part file: discard and restart cleanly from offset 0.
		_ = resp.Body.Close()
		_ = os.Remove(h.partPath())
		_ = os.Remove(h.resumeStatePath())
		h.runSingle(ctx, client, false, pr)
		return
	}
	if resp.StatusCode >= 400 {
		h.setError(fmt.Errorf("HTTP %d", resp.StatusCode))
		return
	}

	var f *os.File
	var expectedTotal int64 = pr.contentLen
	if existing > 0 && resp.StatusCode == http.StatusPartialContent {
		crStart, _, crTotal, crOK := parseContentRange(resp.Header.Get("Content-Range"))
		if !crOK || crStart != existing || (pr.contentLen > 0 && crTotal > 0 && crTotal != pr.contentLen) {
			_ = os.Remove(h.partPath())
			_ = os.Remove(h.resumeStatePath())
			h.setError(fmt.Errorf("invalid Content-Range %q for resume offset %d (probeLen=%d)", resp.Header.Get("Content-Range"), existing, pr.contentLen))
			return
		}
		f, err = os.OpenFile(h.partPath(), os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			h.setError(err)
			return
		}
		h.downloaded.Store(existing)
		if crTotal > 0 {
			expectedTotal = crTotal
		} else if resp.ContentLength > 0 {
			expectedTotal = existing + resp.ContentLength
		}
		if expectedTotal > 0 {
			h.mu.Lock()
			h.totalSize = expectedTotal
			h.mu.Unlock()
		}
	} else {
		f, err = os.Create(h.partPath())
		if err != nil {
			h.setError(err)
			return
		}
		existing = 0
		h.downloaded.Store(0)
		if resp.ContentLength > 0 {
			expectedTotal = resp.ContentLength
			h.mu.Lock()
			h.totalSize = expectedTotal
			h.mu.Unlock()
		}
	}

	fileClosed := false
	closeFile := func() error {
		if fileClosed {
			return nil
		}
		fileClosed = true
		return f.Close()
	}
	defer func() { _ = closeFile() }()

	etag := pr.etag
	if etag == "" {
		etag = strings.TrimSpace(resp.Header.Get("ETag"))
	}
	lastMod := pr.lastModified
	if lastMod == "" {
		lastMod = strings.TrimSpace(resp.Header.Get("Last-Modified"))
	}

	h.mu.Lock()
	h.connections = 1
	h.etag = etag
	h.lastModified = lastMod
	h.mu.Unlock()

	saveSingleState := func() {
		h.saveResumeState(httpResumeState{
			TotalSize:    expectedTotal,
			ETag:         etag,
			LastModified: lastMod,
			SingleOffset: h.downloaded.Load(),
		})
	}

	buf := make([]byte, 64*1024)
	lastFlushTime := time.Now()
	lastFlushBytes := h.downloaded.Load()
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := f.Write(buf[:n]); wErr != nil {
				saveSingleState()
				h.setError(wErr)
				return
			}
			cur := h.downloaded.Add(int64(n))
			if time.Since(lastFlushTime) >= httpStateFlushPeriod || cur-lastFlushBytes >= httpStateFlushBytes {
				saveSingleState()
				lastFlushTime = time.Now()
				lastFlushBytes = cur
			}
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			saveSingleState()
			if ctx.Err() == nil {
				h.setError(rErr)
			}
			return
		}
	}

	if expectedTotal > 0 && h.downloaded.Load() < expectedTotal {
		saveSingleState()
		h.setError(fmt.Errorf("unexpected EOF (%d/%d bytes)", h.downloaded.Load(), expectedTotal))
		return
	}

	if err := closeFile(); err != nil {
		saveSingleState()
		h.setError(err)
		return
	}
	if err := os.Rename(h.partPath(), h.SavePath); err != nil {
		saveSingleState()
		h.setError(err)
		return
	}
	_ = os.Remove(h.resumeStatePath())
	h.markCompleted()
}

func (h *HTTPTask) markCompleted() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.status = "completed"
	h.speed = 0
	h.connections = 0
	h.cancel = nil
}

func (h *HTTPTask) setError(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.status = "error"
	h.errMsg = err.Error()
	h.speed = 0
	h.connections = 0
	h.cancel = nil
}

func (h *HTTPTask) ServeStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", MediaContentType(h.Name))
	w.Header().Set("Accept-Ranges", "bytes")
	if _, err := os.Stat(h.SavePath); err == nil {
		http.ServeFile(w, r, h.SavePath)
		return
	}
	http.ServeFile(w, r, h.partPath())
}
