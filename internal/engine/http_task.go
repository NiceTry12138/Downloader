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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var errRangeIgnored = errors.New("server ignored Range header and returned non-206")

type httpSegmentState struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
	Cur   int64 `json:"cur"`
}

type httpResumeState struct {
	TotalSize int64              `json:"totalSize"`
	Segments  []httpSegmentState `json:"segments"`
}

// HTTPTask implements a resumable, multi-connection segmented HTTP/HTTPS downloader
// with strict HTTP 206 verification (safe fallback to single-stream if server ignores Range),
// real-time speed telemetry, and progressive file playback.
type HTTPTask struct {
	ID        string
	URL       string
	Name      string
	SavePath  string
	CreatedAt time.Time

	mu          sync.RWMutex
	status      string // downloading, paused, completed, error
	errMsg      string
	totalSize   int64
	downloaded  atomic.Int64
	speed       int64
	connections int
	rangeOK     bool

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewHTTPTask(id, rawURL, downloadDir string) (*HTTPTask, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("invalid HTTP/HTTPS URL")
	}
	name := filepath.Base(u.Path)
	if name == "" || name == "/" || name == "." {
		name = fmt.Sprintf("download-%s.bin", id[:minInt(8, len(id))])
	}
	if unesc, err := url.PathUnescape(name); err == nil && unesc != "" {
		name = unesc
	}
	return &HTTPTask{
		ID:        id,
		URL:       rawURL,
		Name:      name,
		SavePath:  filepath.Join(downloadDir, name),
		CreatedAt: time.Now(),
		status:    "downloading",
	}, nil
}

func (h *HTTPTask) resumeStatePath() string {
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
	if deleteFile && h.SavePath != "" {
		_ = os.Remove(h.SavePath)
	}
}

func (h *HTTPTask) run(ctx context.Context) {
	client := &http.Client{Timeout: 0}

	// Probe HEAD for size and Range support
	headReq, err := http.NewRequestWithContext(ctx, http.MethodHead, h.URL, nil)
	if err != nil {
		h.setError(err)
		return
	}
	headReq.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
	headResp, err := client.Do(headReq)
	var contentLen int64 = -1
	acceptRanges := false
	if err == nil {
		_ = headResp.Body.Close()
		if cl := headResp.Header.Get("Content-Length"); cl != "" {
			if n, parseErr := strconv.ParseInt(cl, 10, 64); parseErr == nil && n > 0 {
				contentLen = n
			}
		}
		if strings.Contains(strings.ToLower(headResp.Header.Get("Accept-Ranges")), "bytes") {
			acceptRanges = true
		}
	}

	h.mu.Lock()
	if contentLen > 0 {
		h.totalSize = contentLen
	}
	h.rangeOK = acceptRanges
	h.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(h.SavePath), 0o755); err != nil {
		h.setError(err)
		return
	}

	// If file already exists with exact full size and no in-progress resume state, mark completed.
	if contentLen > 0 {
		if _, stateErr := os.Stat(h.resumeStatePath()); os.IsNotExist(stateErr) {
			if fi, statErr := os.Stat(h.SavePath); statErr == nil && fi.Size() == contentLen {
				h.downloaded.Store(contentLen)
				h.markCompleted()
				return
			}
		}
	}

	// Multi-connection segmented download with strict HTTP 206 verification & resume state
	if acceptRanges && contentLen >= 4*1024*1024 {
		err := h.runSegmented(ctx, client, contentLen, 8)
		if errors.Is(err, errRangeIgnored) {
			// Server advertised Accept-Ranges but returned 200 OK ignoring Range:
			// safely fall back to single-stream download from offset 0.
			_ = os.Remove(h.resumeStatePath())
			_ = os.Remove(h.SavePath)
			h.runSingle(ctx, client, false)
		}
		return
	}
	h.runSingle(ctx, client, acceptRanges)
}

func (h *HTTPTask) loadResumeState(total int64, workers int) ([]httpSegmentState, bool) {
	data, err := os.ReadFile(h.resumeStatePath())
	if err == nil {
		var rs httpResumeState
		if json.Unmarshal(data, &rs) == nil && rs.TotalSize == total && len(rs.Segments) > 0 {
			if fi, statErr := os.Stat(h.SavePath); statErr == nil && fi.Size() == total {
				return rs.Segments, true
			}
		}
	}
	segSize := total / int64(workers)
	segs := make([]httpSegmentState, workers)
	for i := 0; i < workers; i++ {
		start := int64(i) * segSize
		end := start + segSize - 1
		if i == workers-1 {
			end = total - 1
		}
		segs[i] = httpSegmentState{Start: start, End: end, Cur: start}
	}
	return segs, false
}

func (h *HTTPTask) saveResumeState(total int64, segs []httpSegmentState) {
	data, err := json.Marshal(httpResumeState{TotalSize: total, Segments: segs})
	if err != nil {
		return
	}
	_ = os.WriteFile(h.resumeStatePath(), data, 0o644)
}

func (h *HTTPTask) runSegmented(ctx context.Context, client *http.Client, total int64, workers int) error {
	segs, resumed := h.loadResumeState(total, workers)

	f, err := os.OpenFile(h.SavePath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		h.setError(err)
		return err
	}
	defer f.Close()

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
	var wg sync.WaitGroup
	errCh := make(chan error, len(segs))

	for idx := range segs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			segMu.Lock()
			cur := segs[i].Cur
			end := segs[i].End
			segMu.Unlock()
			if cur > end {
				return // segment already completed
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
			defer resp.Body.Close()

			// Strict 206 Partial Content check: if server ignores Range and returns 200,
			// abort all workers immediately to prevent corrupting offsets and fall back to single-stream.
			if resp.StatusCode != http.StatusPartialContent {
				if resp.StatusCode == http.StatusOK {
					cancelSegs()
					errCh <- errRangeIgnored
					return
				}
				errCh <- fmt.Errorf("HTTP %d", resp.StatusCode)
				return
			}

			expected := end - cur + 1
			limited := io.LimitReader(resp.Body, expected)
			buf := make([]byte, 64*1024)
			offset := cur
			for {
				n, rErr := limited.Read(buf)
				if n > 0 {
					if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
						errCh <- wErr
						return
					}
					offset += int64(n)
					h.downloaded.Add(int64(n))
					segMu.Lock()
					segs[i].Cur = offset
					segMu.Unlock()
				}
				if rErr == io.EOF {
					if offset <= end {
						errCh <- fmt.Errorf("segment %d truncated (%d/%d)", i, offset-cur, expected)
					}
					return
				}
				if rErr != nil {
					errCh <- rErr
					return
				}
			}
		}(idx)
	}

	wg.Wait()
	close(errCh)

	// Always persist segment progress when paused or interrupted
	if ctx.Err() != nil {
		segMu.Lock()
		h.saveResumeState(total, segs)
		segMu.Unlock()
		return ctx.Err()
	}

	var firstErr error
	for e := range errCh {
		if errors.Is(e, errRangeIgnored) {
			return errRangeIgnored
		}
		if firstErr == nil && e != nil {
			firstErr = e
		}
	}
	if firstErr != nil {
		segMu.Lock()
		h.saveResumeState(total, segs)
		segMu.Unlock()
		h.setError(firstErr)
		return firstErr
	}

	_ = os.Remove(h.resumeStatePath())
	h.markCompleted()
	return nil
}

func (h *HTTPTask) runSingle(ctx context.Context, client *http.Client, allowResume bool) {
	var existing int64
	if allowResume {
		if fi, err := os.Stat(h.SavePath); err == nil && fi.Size() > 0 {
			existing = fi.Size()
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
		h.downloaded.Store(existing)
		h.markCompleted()
		return
	}
	if resp.StatusCode >= 400 {
		h.setError(fmt.Errorf("HTTP %d", resp.StatusCode))
		return
	}

	var f *os.File
	if existing > 0 && resp.StatusCode == http.StatusPartialContent {
		f, err = os.OpenFile(h.SavePath, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			h.setError(err)
			return
		}
		h.downloaded.Store(existing)
		if resp.ContentLength > 0 {
			h.mu.Lock()
			h.totalSize = existing + resp.ContentLength
			h.mu.Unlock()
		}
	} else {
		f, err = os.Create(h.SavePath)
		if err != nil {
			h.setError(err)
			return
		}
		h.downloaded.Store(0)
		if resp.ContentLength > 0 {
			h.mu.Lock()
			h.totalSize = resp.ContentLength
			h.mu.Unlock()
		}
	}
	defer f.Close()

	h.mu.Lock()
	h.connections = 1
	h.mu.Unlock()

	buf := make([]byte, 64*1024)
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := f.Write(buf[:n]); wErr != nil {
				h.setError(wErr)
				return
			}
			h.downloaded.Add(int64(n))
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			if ctx.Err() == nil {
				h.setError(rErr)
			}
			return
		}
	}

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
	http.ServeFile(w, r, h.SavePath)
}
