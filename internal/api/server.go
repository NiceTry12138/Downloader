package api

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/NiceTry12138/Downloader/internal/engine"
	"github.com/NiceTry12138/Downloader/web"
)

type Server struct {
	eng       *engine.Engine
	baseURL   string
	authToken string
	mux       *http.ServeMux
}

func NewServer(eng *engine.Engine) *Server {
	s := &Server{
		eng: eng,
		mux: http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *Server) SetBaseURL(u string) {
	s.baseURL = strings.TrimRight(u, "/")
}

func (s *Server) SetAuthToken(token string) {
	s.authToken = strings.TrimSpace(token)
}

func (s *Server) isAuthorized(r *http.Request) bool {
	if s.authToken == "" {
		return true
	}
	// Check Bearer header first, then ?token= query param (for <video> / external players)
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		got := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.authToken)) == 1 {
			return true
		}
	}
	if qTok := r.URL.Query().Get("token"); qTok != "" {
		if subtle.ConstantTimeCompare([]byte(qTok), []byte(s.authToken)) == 1 {
			return true
		}
	}
	return false
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if s.authToken != "" && (strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/stream/")) {
		if !s.isAuthorized(r) {
			writeErr(w, http.StatusUnauthorized, "unauthorized: missing or invalid token")
			return
		}
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("/api/health", s.handleHealth)
	s.mux.HandleFunc("/api/stats", s.handleStats)
	s.mux.HandleFunc("/api/settings", s.handleSettings)
	s.mux.HandleFunc("/api/debug", s.handleDebug)
	s.mux.HandleFunc("/api/tasks", s.handleTasks)
	s.mux.HandleFunc("/api/tasks/torrent", s.handleUploadTorrent)
	s.mux.HandleFunc("/api/tasks/", s.handleTaskAction)
	s.mux.HandleFunc("/api/open-folder", s.handleOpenFolder)
	s.mux.HandleFunc("/api/open-player", s.handleOpenExternalPlayer)
	s.mux.HandleFunc("/api/relay/", s.handleRelayProxy)
	s.mux.HandleFunc("/api/pull-from-relay", s.handlePullFromRelay)
	s.mux.HandleFunc("/stream/", s.handleStream)

	staticFS, err := fs.Sub(web.StaticFiles, "static")
	if err == nil {
		s.mux.Handle("/", http.FileServer(http.FS(staticFS)))
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"platform": runtime.GOOS + "/" + runtime.GOARCH,
		"baseUrl":  s.baseURL,
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.eng.GlobalStats())
}

func (s *Server) handleSettings(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, s.eng.GetSettings())
	case http.MethodPost:
		var req engine.Settings
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if err := s.eng.UpdateSettings(req); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, s.eng.GetSettings())
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleDebug(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(s.eng.GetDebugStatus()))
}

func (s *Server) handleTasks(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{
			"tasks": s.eng.ListTasks(),
			"stats": s.eng.GlobalStats(),
		})
	case http.MethodPost:
		var req struct {
			URI      string   `json:"uri"`
			WebSeeds []string `json:"webSeeds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		uri := strings.TrimSpace(req.URI)
		if uri == "" {
			writeErr(w, http.StatusBadRequest, "uri is required")
			return
		}
		var (
			snap *engine.TaskSnapshot
			err  error
		)
		lower := strings.ToLower(uri)
		if strings.HasPrefix(lower, "magnet:") {
			snap, err = s.eng.AddMagnet(r.Context(), uri, req.WebSeeds)
		} else if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
			snap, err = s.eng.AddHTTP(uri)
		} else {
			writeErr(w, http.StatusBadRequest, "unsupported URI scheme (use magnet:, http://, or https://)")
			return
		}
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusCreated, snap)
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleUploadTorrent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if err := r.ParseMultipartForm(16 << 20); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid multipart form")
		return
	}
	file, _, err := r.FormFile("file")
	if err != nil {
		writeErr(w, http.StatusBadRequest, "missing torrent file field")
		return
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 16<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "failed to read torrent file")
		return
	}
	var webSeeds []string
	if raw := strings.TrimSpace(r.FormValue("webSeeds")); raw != "" {
		for _, line := range strings.Split(raw, "\n") {
			if line = strings.TrimSpace(line); line != "" {
				webSeeds = append(webSeeds, line)
			}
		}
	}
	snap, err := s.eng.AddTorrentBytes(data, webSeeds)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, snap)
}

func (s *Server) handleTaskAction(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/tasks/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeErr(w, http.StatusNotFound, "missing task id")
		return
	}
	taskID := parts[0]

	// GET /api/tasks/{id}
	if len(parts) == 1 && r.Method == http.MethodGet {
		snap, ok := s.eng.GetTask(taskID)
		if !ok {
			writeErr(w, http.StatusNotFound, "task not found")
			return
		}
		writeJSON(w, http.StatusOK, snap)
		return
	}

	// DELETE /api/tasks/{id}?deleteFiles=true
	if len(parts) == 1 && r.Method == http.MethodDelete {
		delFiles := r.URL.Query().Get("deleteFiles") == "true"
		if err := s.eng.RemoveTask(taskID, delFiles); err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return
	}

	if len(parts) < 2 || r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "unsupported action")
		return
	}

	switch parts[1] {
	case "pause":
		if err := s.eng.PauseTask(taskID); err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case "resume":
		if err := s.eng.ResumeTask(taskID); err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case "webseeds":
		var req struct {
			URLs []string `json:"urls"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if err := s.eng.InjectWebSeeds(taskID, req.URLs); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case "trackers":
		var req struct {
			URLs []string `json:"urls"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if err := s.eng.InjectTrackers(taskID, req.URLs); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case "reannounce":
		if err := s.eng.ReannounceTask(taskID); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	case "file":
		var req struct {
			Index    int  `json:"index"`
			Selected bool `json:"selected"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		if err := s.eng.SetFileSelected(taskID, req.Index, req.Selected); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	default:
		writeErr(w, http.StatusNotFound, "unknown task action")
	}
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/stream/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) < 2 {
		writeErr(w, http.StatusBadRequest, "usage: /stream/{taskId}/{fileIndex}")
		return
	}
	taskID := parts[0]
	fileIdx, err := strconv.Atoi(parts[1])
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid file index")
		return
	}
	if err := s.eng.ServeStream(w, r, taskID, fileIdx); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
	}
}

func (s *Server) handleOpenFolder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Path string `json:"path"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	target := strings.TrimSpace(req.Path)
	if target == "" {
		target = s.eng.DownloadDir()
	}
	target = filepath.Clean(target)
	if runtime.GOOS == "darwin" {
		_ = exec.Command("open", target).Start()
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "path": target})
}

func (s *Server) handleOpenExternalPlayer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		StreamURL string `json:"streamUrl"`
		Player    string `json:"player"` // iina, vlc, quicktime, default
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.StreamURL == "" {
		writeErr(w, http.StatusBadRequest, "streamUrl is required")
		return
	}
	if runtime.GOOS == "darwin" {
		var cmd *exec.Cmd
		switch strings.ToLower(req.Player) {
		case "iina":
			cmd = exec.Command("open", "-a", "IINA", req.StreamURL)
		case "vlc":
			cmd = exec.Command("open", "-a", "VLC", req.StreamURL)
		case "quicktime":
			cmd = exec.Command("open", "-a", "QuickTime Player", req.StreamURL)
		default:
			cmd = exec.Command("open", req.StreamURL)
		}
		if err := cmd.Start(); err != nil {
			writeErr(w, http.StatusInternalServerError, fmt.Sprintf("failed to launch player: %v", err))
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleRelayProxy(w http.ResponseWriter, r *http.Request) {
	settings := s.eng.GetSettings()
	if settings.RelayURL == "" {
		writeErr(w, http.StatusBadRequest, "未配置云端中转服务器地址（请在左下角「⚙️ 代理/中转设置」填写）")
		return
	}
	target, err := url.Parse(settings.RelayURL)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid relay URL: "+err.Error())
		return
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.FlushInterval = -1
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origDirector(req)
		req.Host = target.Host
		subPath := strings.TrimPrefix(r.URL.Path, "/api/relay")
		if !strings.HasPrefix(subPath, "/") {
			subPath = "/" + subPath
		}
		req.URL.Path = subPath
		req.URL.RawPath = ""
		if settings.RelayToken != "" {
			req.Header.Set("Authorization", "Bearer "+settings.RelayToken)
		}
	}
	proxy.ErrorHandler = func(rw http.ResponseWriter, req *http.Request, pErr error) {
		writeErr(rw, http.StatusBadGateway, fmt.Sprintf("无法连接云端中转服务器 (%s): %v", settings.RelayURL, pErr))
	}
	proxy.ServeHTTP(w, r)
}

func (s *Server) handlePullFromRelay(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	settings := s.eng.GetSettings()
	if settings.RelayURL == "" {
		writeErr(w, http.StatusBadRequest, "relay URL not configured")
		return
	}
	var req struct {
		TaskID  string `json:"taskId"`
		FileIdx int    `json:"fileIdx"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID == "" {
		writeErr(w, http.StatusBadRequest, "taskId is required")
		return
	}
	pullURL := fmt.Sprintf("%s/stream/%s/%d", settings.RelayURL, req.TaskID, req.FileIdx)
	if settings.RelayToken != "" {
		pullURL += "?token=" + url.QueryEscape(settings.RelayToken)
	}
	snap, err := s.eng.AddHTTP(pullURL)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, snap)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}
