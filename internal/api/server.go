package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/NiceTry12138/Downloader/internal/accel"
	"github.com/NiceTry12138/Downloader/internal/engine"
	"github.com/NiceTry12138/Downloader/web"
)

type Server struct {
	eng            *engine.Engine
	baseURL        string
	authToken      string
	edgeAdminToken string
	priorityTokens []string
	mux            *http.ServeMux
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

func (s *Server) SetEdgeAdminToken(token string) {
	s.edgeAdminToken = strings.TrimSpace(token)
}

// SetPriorityTokens registers dedicated Bearer tokens whose holders receive the "priority" entitlement tier.
// Tier is strictly bound to the authenticated credential, never to client-supplied JSON subject strings.
func (s *Server) SetPriorityTokens(tokens []string) {
	var clean []string
	for _, t := range tokens {
		if t = strings.TrimSpace(t); t != "" {
			clean = append(clean, t)
		}
	}
	s.priorityTokens = clean
}

// SetContentSigningKey configures the shared HMAC secret used to sign/verify short-lived
// /api/accel/content/{sha256} URLs across Control Plane and Edge nodes.
func (s *Server) SetContentSigningKey(secret string) {
	if auth := s.eng.AccelFeedAuthority(); auth != nil {
		auth.SetContentSigningKey(secret)
	}
}

func (s *Server) extractBearerOrQueryToken(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	}
	if qTok := r.URL.Query().Get("token"); qTok != "" {
		return qTok
	}
	return ""
}

func (s *Server) isPriorityToken(tok string) bool {
	if tok == "" {
		return false
	}
	for _, pt := range s.priorityTokens {
		if subtle.ConstantTimeCompare([]byte(tok), []byte(pt)) == 1 {
			return true
		}
	}
	return false
}

func tokenSubject(prefix, tok string) string {
	sum := sha256.Sum256([]byte(tok))
	return prefix + ":" + hex.EncodeToString(sum[:6])
}

func (s *Server) signContentQuery(sha256Hex string) string {
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		return ""
	}
	return auth.SignContentQuery(sha256Hex, 10*time.Minute)
}

func (s *Server) isSignedContentRequest(r *http.Request) bool {
	if !strings.HasPrefix(r.URL.Path, "/api/accel/content/") {
		return false
	}
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		return false
	}
	sha := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/accel/content/"), "/")
	return auth.VerifyContentQuery(sha, r.URL.Query(), time.Now().Unix()) == nil
}

func (s *Server) isAuthorized(r *http.Request) bool {
	if s.authToken == "" && len(s.priorityTokens) == 0 {
		return true
	}
	// Content endpoint accepts short-lived signed content URLs without exposing global authToken.
	if s.isSignedContentRequest(r) {
		return true
	}
	got := s.extractBearerOrQueryToken(r)
	if got == "" {
		return false
	}
	if s.authToken != "" && subtle.ConstantTimeCompare([]byte(got), []byte(s.authToken)) == 1 {
		return true
	}
	if s.isPriorityToken(got) {
		return true
	}
	return false
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Entitlement-Token, X-Edge-Token")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if (s.authToken != "" || len(s.priorityTokens) > 0) && (strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/stream/")) {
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
	s.mux.HandleFunc("/api/accel/metadata/", s.handleAccelMetadata)
	s.mux.HandleFunc("/api/accel/index/announce", s.handleAccelIndexAnnounce)
	s.mux.HandleFunc("/api/accel/index/lookup", s.handleAccelIndexLookup)
	s.mux.HandleFunc("/api/accel/content/", s.handleAccelContent)
	s.mux.HandleFunc("/api/accel/feed/pubkey", s.handleAccelFeedPubKey)
	s.mux.HandleFunc("/api/accel/feed/", s.handleAccelFeed)
	s.mux.HandleFunc("/api/accel/entitlement/refresh", s.handleAccelEntitlementRefresh)
	s.mux.HandleFunc("/api/accel/entitlement/claims", s.handleAccelEntitlementClaims)
	s.mux.HandleFunc("/api/accel/edges/register", s.handleAccelEdgeRegister)
	s.mux.HandleFunc("/api/accel/edges", s.handleAccelEdgeList)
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
		res, err := s.eng.UpdateSettings(req)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, res)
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

func (s *Server) requestBaseURL(r *http.Request) string {
	if r.Host != "" {
		scheme := "http"
		if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
			scheme = "https"
		}
		return scheme + "://" + r.Host
	}
	return s.baseURL
}

// handleAccelMetadata implements OCP-01 Metadata Registry:
//
//	GET  /api/accel/metadata/{infohash}        -> application/x-bittorrent
//	HEAD /api/accel/metadata/{infohash}        -> 200 / 404
//	GET  /api/accel/metadata/{infohash}/exists -> {"exists": bool}
//	PUT  /api/accel/metadata/{infohash}        -> publish verified .torrent
func (s *Server) handleAccelMetadata(w http.ResponseWriter, r *http.Request) {
	store := s.eng.AccelMetadataStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, "metadata store unavailable")
		return
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/accel/metadata/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeErr(w, http.StatusBadRequest, "missing infohash")
		return
	}
	infoHash, err := accel.NormalizeInfoHash(parts[0])
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	if len(parts) == 2 && parts[1] == "exists" && r.Method == http.MethodGet {
		if store.Exists(infoHash) {
			writeJSON(w, http.StatusOK, map[string]any{"exists": true, "infohash": infoHash})
		} else {
			writeJSON(w, http.StatusNotFound, map[string]any{"exists": false, "infohash": infoHash})
		}
		return
	}

	switch r.Method {
	case http.MethodHead:
		if store.Exists(infoHash) {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	case http.MethodGet:
		data, getErr := store.Get(infoHash)
		if getErr != nil {
			if errors.Is(getErr, accel.ErrMetadataNotFound) {
				writeErr(w, http.StatusNotFound, "metadata not found")
				return
			}
			writeErr(w, http.StatusInternalServerError, getErr.Error())
			return
		}
		w.Header().Set("Content-Type", "application/x-bittorrent")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	case http.MethodPut:
		raw, readErr := io.ReadAll(io.LimitReader(r.Body, accel.MaxMetadataBytes+1))
		if readErr != nil {
			writeErr(w, http.StatusBadRequest, "failed to read body")
			return
		}
		if err := store.Put(infoHash, raw); err != nil {
			code := http.StatusBadRequest
			if errors.Is(err, accel.ErrMetadataTooLarge) {
				code = http.StatusRequestEntityTooLarge
			}
			writeErr(w, code, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "infohash": infoHash})
	default:
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// handleAccelIndexAnnounce implements OCP-02 POST /api/accel/index/announce.
func (s *Server) handleAccelIndexAnnounce(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	store := s.eng.AccelContentStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, "content store unavailable")
		return
	}
	var m accel.ContentManifest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&m); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON manifest")
		return
	}
	if err := store.Announce(m); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "infohash": strings.ToLower(strings.TrimSpace(m.InfoHash))})
}

// handleAccelIndexLookup implements OCP-02 GET /api/accel/index/lookup?infohash=... or ?sha256=...&size=...
func (s *Server) handleAccelIndexLookup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	store := s.eng.AccelContentStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, "content store unavailable")
		return
	}
	baseURL := s.requestBaseURL(r)
	q := r.URL.Query()
	if ih := strings.TrimSpace(q.Get("infohash")); ih != "" {
		manifest, ok := store.LookupByInfoHash(ih, baseURL, s.signContentQuery)
		if !ok {
			writeErr(w, http.StatusNotFound, "manifest not found")
			return
		}
		writeJSON(w, http.StatusOK, manifest)
		return
	}
	if sha := strings.TrimSpace(q.Get("sha256")); sha != "" {
		var size int64
		if szStr := strings.TrimSpace(q.Get("size")); szStr != "" {
			size, _ = strconv.ParseInt(szStr, 10, 64)
		}
		sources, ok := store.LookupBySHA256(sha, size, baseURL, s.signContentQuery)
		if !ok {
			writeErr(w, http.StatusNotFound, "no sources found for sha256")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sha256": sha, "sources": sources})
		return
	}
	writeErr(w, http.StatusBadRequest, "query parameter infohash or sha256 is required")
}

// handleAccelContent implements OCP-02 GET /api/accel/content/{sha256} with full HTTP Range / 206 support.
func (s *Server) handleAccelContent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	store := s.eng.AccelContentStore()
	if store == nil {
		writeErr(w, http.StatusServiceUnavailable, "content store unavailable")
		return
	}
	sha := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/accel/content/"), "/")
	localPath, _, ok := store.ResolveLocalFile(sha)
	if !ok {
		writeErr(w, http.StatusNotFound, "content not available on this node")
		return
	}
	f, err := os.Open(localPath)
	if err != nil {
		writeErr(w, http.StatusNotFound, "content file unreadable")
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	http.ServeContent(w, r, filepath.Base(localPath), time.Time{}, f)
}

func (s *Server) handleAccelFeedPubKey(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		writeErr(w, http.StatusServiceUnavailable, "feed authority unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"publicKey": auth.PublicKeyBase64()})
}

func (s *Server) resolveEntitlementTier(r *http.Request) (string, *accel.EntitlementClaims) {
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		return "standard", nil
	}
	tok := strings.TrimSpace(r.Header.Get("X-Entitlement-Token"))
	if tok == "" {
		tok = strings.TrimSpace(r.URL.Query().Get("entitlement"))
	}
	if tok == "" {
		return "standard", nil
	}
	claims, err := auth.VerifyEntitlement(tok, time.Now().Unix())
	if err != nil || claims == nil {
		return "standard", nil
	}
	return claims.Tier, claims
}

// handleAccelFeed implements OCP-03 GET /api/accel/feed/{taskKey} (JSON or SSE).
func (s *Server) handleAccelFeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		writeErr(w, http.StatusServiceUnavailable, "feed authority unavailable")
		return
	}
	taskKey := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/accel/feed/"), "/")
	if taskKey == "" {
		writeErr(w, http.StatusBadRequest, "missing taskKey")
		return
	}

	baseURL := s.requestBaseURL(r)

	buildSignedFeed := func() (*accel.ResourceFeed, error) {
		// Re-evaluate entitlement on every generation (including each SSE watch tick)
		// so expired priority tokens downgrade immediately.
		tier, _ := s.resolveEntitlementTier(r)
		allowPriority := tier == "priority"

		var resources []accel.FeedResource
		seenURL := make(map[string]struct{})
		addRes := func(fr accel.FeedResource) {
			if _, dup := seenURL[fr.URL]; dup || fr.URL == "" {
				return
			}
			seenURL[fr.URL] = struct{}{}
			resources = append(resources, fr)
		}

		infoHash := strings.TrimPrefix(strings.ToLower(taskKey), "btih:")
		if cStore := s.eng.AccelContentStore(); cStore != nil {
			if manifest, ok := cStore.LookupByInfoHash(infoHash, baseURL, s.signContentQuery); ok {
				// Include healthy EdgePool nodes hosting this file with short-lived signed content URLs
				// (verified by Edge nodes sharing -content-key; never embeds Edge management tokens).
				if edgePool := s.eng.AccelEdgePool(); edgePool != nil && len(manifest.Files) == 1 {
					sha := manifest.Files[0].SHA256
					signedQ := s.signContentQuery(sha)
					for idx, node := range edgePool.SelectNodesForContent(sha, allowPriority) {
						u := node.BaseURL + "/api/accel/content/" + sha
						if signedQ != "" {
							u += "?" + signedQ
						}
						addRes(accel.FeedResource{
							Kind:     "edge",
							URL:      u,
							TTL:      300,
							Tier:     node.Tier,
							Priority: 100 - idx,
						})
					}
				}
				for _, src := range manifest.Sources {
					if src.Tier == "priority" && !allowPriority {
						continue
					}
					kind := src.Kind
					if kind == "" || kind == "seedbox" {
						kind = "webseed"
					}
					addRes(accel.FeedResource{
						Kind:     kind,
						URL:      src.URL,
						TTL:      300,
						Tier:     src.Tier,
						Priority: 50,
					})
				}
			}
		}
		return auth.SignFeed(taskKey, tier, resources, 5*time.Minute)
	}

	feed, err := buildSignedFeed()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}

	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)
		writeSSE := func(f *accel.ResourceFeed) {
			data, _ := json.Marshal(f)
			_, _ = fmt.Fprintf(w, "event: feed\ndata: %s\n\n", data)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
		writeSSE(feed)
		if r.URL.Query().Get("watch") == "1" {
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-ticker.C:
					if nextFeed, fErr := buildSignedFeed(); fErr == nil {
						writeSSE(nextFeed)
					}
				}
			}
		}
		return
	}
	writeJSON(w, http.StatusOK, feed)
}

func (s *Server) handleAccelEntitlementRefresh(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		writeErr(w, http.StatusServiceUnavailable, "feed authority unavailable")
		return
	}
	// Derive tier and subject strictly from the authenticated caller credential;
	// never trust client-supplied JSON sub to elevate tier.
	callerTok := s.extractBearerOrQueryToken(r)
	tier := "standard"
	sub := "standard-client"
	if s.isPriorityToken(callerTok) {
		tier = "priority"
		sub = tokenSubject("pri", callerTok)
	} else if callerTok != "" {
		sub = tokenSubject("std", callerTok)
	}
	token, claims, err := auth.IssueEntitlement(sub, tier, 15*time.Minute)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": token, "claims": claims})
}

func (s *Server) handleAccelEntitlementClaims(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	auth := s.eng.AccelFeedAuthority()
	if auth == nil {
		writeErr(w, http.StatusServiceUnavailable, "feed authority unavailable")
		return
	}
	tok := strings.TrimSpace(r.Header.Get("X-Entitlement-Token"))
	if tok == "" {
		tok = strings.TrimSpace(r.URL.Query().Get("entitlement"))
	}
	claims, err := auth.VerifyEntitlement(tok, time.Now().Unix())
	if err != nil {
		writeErr(w, http.StatusUnauthorized, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, claims)
}

func (s *Server) handleAccelEdgeRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	pool := s.eng.AccelEdgePool()
	if pool == nil {
		writeErr(w, http.StatusServiceUnavailable, "edge pool unavailable")
		return
	}
	edgeAdminAuthed := false
	if s.edgeAdminToken != "" {
		got := strings.TrimSpace(r.Header.Get("X-Edge-Token"))
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.edgeAdminToken)) != 1 {
			writeErr(w, http.StatusForbidden, "forbidden: valid X-Edge-Token required for edge registration")
			return
		}
		edgeAdminAuthed = true
	}
	var node accel.EdgeNode
	if err := json.NewDecoder(io.LimitReader(r.Body, 1024*1024)).Decode(&node); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON edge node")
		return
	}
	// Only edge-admin authenticated registrations may claim priority tier; otherwise force standard.
	if !edgeAdminAuthed {
		node.Tier = "standard"
	}
	if err := pool.Register(node); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "id": node.ID, "tier": node.Tier})
}

func (s *Server) handleAccelEdgeList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	pool := s.eng.AccelEdgePool()
	if pool == nil {
		writeErr(w, http.StatusServiceUnavailable, "edge pool unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": pool.ListNodes()})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}
