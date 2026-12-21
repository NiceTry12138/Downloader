package engine

import (
	"context"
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

// HTTPTask implements a multi-connection segmented HTTP/HTTPS downloader
// with pause/resume, real-time speed telemetry, and progressive file playback.
type HTTPTask struct {
	ID         string
	URL        string
	Name       string
	SavePath   string
	CreatedAt  time.Time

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
		name = fmt.Sprintf("download-%s.bin", id[:8])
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

func (h *HTTPTask) Start(parentCtx context.Context) {
	h.mu.Lock()
	if h.cancel != nil {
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

	// Multi-connection segmented download if server supports Range and file >= 4MB
	if acceptRanges && contentLen >= 4*1024*1024 {
		h.runSegmented(ctx, client, contentLen, 8)
		return
	}
	h.runSingle(ctx, client)
}

func (h *HTTPTask) runSegmented(ctx context.Context, client *http.Client, total int64, workers int) {
	f, err := os.OpenFile(h.SavePath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		h.setError(err)
		return
	}
	defer f.Close()
	if err := f.Truncate(total); err != nil {
		h.setError(err)
		return
	}

	h.downloaded.Store(0)
	h.mu.Lock()
	h.connections = workers
	h.mu.Unlock()

	segSize := total / int64(workers)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		start := int64(i) * segSize
		end := start + segSize - 1
		if i == workers-1 {
			end = total - 1
		}
		wg.Add(1)
		go func(s, e int64) {
			defer wg.Done()
			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, h.URL, nil)
			if reqErr != nil {
				errCh <- reqErr
				return
			}
			req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", s, e))
			resp, doErr := client.Do(req)
			if doErr != nil {
				errCh <- doErr
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("HTTP %d", resp.StatusCode)
				return
			}
			buf := make([]byte, 64*1024)
			offset := s
			for {
				n, rErr := resp.Body.Read(buf)
				if n > 0 {
					if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
						errCh <- wErr
						return
					}
					offset += int64(n)
					h.downloaded.Add(int64(n))
				}
				if rErr == io.EOF {
					return
				}
				if rErr != nil {
					errCh <- rErr
					return
				}
			}
		}(start, end)
	}

	wg.Wait()
	close(errCh)

	if ctx.Err() != nil {
		return
	}
	for e := range errCh {
		if e != nil {
			h.setError(e)
			return
		}
	}

	h.mu.Lock()
	h.status = "completed"
	h.speed = 0
	h.connections = 0
	h.cancel = nil
	h.mu.Unlock()
}

func (h *HTTPTask) runSingle(ctx context.Context, client *http.Client) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL, nil)
	if err != nil {
		h.setError(err)
		return
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 Downloader/1.0")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			h.setError(err)
		}
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		h.setError(fmt.Errorf("HTTP %d", resp.StatusCode))
		return
	}
	if resp.ContentLength > 0 {
		h.mu.Lock()
		h.totalSize = resp.ContentLength
		h.mu.Unlock()
	}

	f, err := os.Create(h.SavePath)
	if err != nil {
		h.setError(err)
		return
	}
	defer f.Close()

	h.downloaded.Store(0)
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

	h.mu.Lock()
	h.status = "completed"
	h.speed = 0
	h.connections = 0
	h.cancel = nil
	h.mu.Unlock()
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
