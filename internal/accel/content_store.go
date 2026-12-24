package accel

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalidSHA256   = errors.New("invalid sha256 (expected 64-char hex)")
	ErrContentNotFound = errors.New("content not found")
)

type ContentFileEntry struct {
	Path        string   `json:"path"`
	Length      int64    `json:"length"`
	SHA256      string   `json:"sha256"`
	BlockSize   int64    `json:"blockSize,omitempty"`
	BlockHashes []string `json:"blockHashes,omitempty"`
}

type ContentSource struct {
	Kind      string `json:"kind"` // webseed, edge, seedbox, http-mirror
	URL       string `json:"url"`
	ExpiresAt int64  `json:"expiresAt,omitempty"`
	Size      int64  `json:"size,omitempty"`
	InfoHash  string `json:"infohash,omitempty"`
	Tier      string `json:"tier,omitempty"`
}

type ContentManifest struct {
	InfoHash  string             `json:"infohash"`
	Name      string             `json:"name,omitempty"`
	Files     []ContentFileEntry `json:"files"`
	CreatedAt int64              `json:"createdAt"`
	Sources   []ContentSource    `json:"sources,omitempty"`
}

type localFileRecord struct {
	SHA256          string `json:"sha256"`
	LocalPath       string `json:"localPath"`
	Length          int64  `json:"length"`
	ModTimeUnixNano int64  `json:"modTimeUnixNano,omitempty"`
}

type persistedContentIndex struct {
	Manifests  map[string]*ContentManifest `json:"manifests"`
	LocalFiles map[string]localFileRecord  `json:"localFiles"`
}

// ContentStore maintains the OCP-02 Content Index mapping infohash/sha256 to file manifests,
// announced sources, and local content-addressed files hosted by this Seedbox/Relay.
type ContentStore struct {
	mu         sync.RWMutex
	indexPath  string
	manifests  map[string]*ContentManifest
	bySHA256   map[string]map[string]struct{} // sha256 -> set of infohashes
	localFiles map[string]localFileRecord     // sha256 -> local disk path
}

func NewContentStore(stateDir string) (*ContentStore, error) {
	dir := filepath.Join(stateDir, "accel")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create accel dir: %w", err)
	}
	cs := &ContentStore{
		indexPath:  filepath.Join(dir, "content_index.json"),
		manifests:  make(map[string]*ContentManifest),
		bySHA256:   make(map[string]map[string]struct{}),
		localFiles: make(map[string]localFileRecord),
	}
	cs.load()
	return cs, nil
}

func NormalizeSHA256(h string) (string, error) {
	h = strings.ToLower(strings.TrimSpace(h))
	h = strings.TrimPrefix(h, "sha256:")
	if len(h) != 64 {
		return "", ErrInvalidSHA256
	}
	if _, err := hex.DecodeString(h); err != nil {
		return "", ErrInvalidSHA256
	}
	return h, nil
}

func isHTTPURL(u string) bool {
	u = strings.TrimSpace(u)
	return strings.HasPrefix(u, "http://") || strings.HasPrefix(u, "https://")
}

// Announce registers or updates a ContentManifest in the index, cleaning up stale reverse SHA-256 mappings.
func (s *ContentStore) Announce(m ContentManifest) error {
	ih, err := NormalizeInfoHash(m.InfoHash)
	if err != nil {
		return err
	}
	m.InfoHash = ih
	if m.CreatedAt <= 0 {
		m.CreatedAt = time.Now().Unix()
	}

	cleanFiles := make([]ContentFileEntry, 0, len(m.Files))
	for _, f := range m.Files {
		h, hErr := NormalizeSHA256(f.SHA256)
		if hErr != nil {
			return fmt.Errorf("file %q: %w", f.Path, hErr)
		}
		f.SHA256 = h
		cleanFiles = append(cleanFiles, f)
	}
	m.Files = cleanFiles

	// Validate and deduplicate sources (http/https only)
	seenURL := make(map[string]struct{})
	cleanSources := make([]ContentSource, 0, len(m.Sources))
	for _, src := range m.Sources {
		src.URL = strings.TrimSpace(src.URL)
		if !isHTTPURL(src.URL) {
			continue
		}
		if _, ok := seenURL[src.URL]; ok {
			continue
		}
		seenURL[src.URL] = struct{}{}
		if src.Kind == "" {
			src.Kind = "webseed"
		}
		src.InfoHash = ih
		cleanSources = append(cleanSources, src)
	}
	m.Sources = cleanSources

	s.mu.Lock()
	if existing, ok := s.manifests[ih]; ok {
		// Remove stale reverse-index entries for files no longer in the manifest
		for _, oldFile := range existing.Files {
			if set := s.bySHA256[oldFile.SHA256]; set != nil {
				delete(set, ih)
				if len(set) == 0 {
					delete(s.bySHA256, oldFile.SHA256)
				}
			}
		}
		// Merge existing non-expired sources that aren't already present
		now := time.Now().Unix()
		for _, oldSrc := range existing.Sources {
			if oldSrc.ExpiresAt > 0 && now >= oldSrc.ExpiresAt {
				continue
			}
			if _, dup := seenURL[oldSrc.URL]; !dup {
				seenURL[oldSrc.URL] = struct{}{}
				m.Sources = append(m.Sources, oldSrc)
			}
		}
	}
	cp := m
	s.manifests[ih] = &cp
	for _, f := range cp.Files {
		if s.bySHA256[f.SHA256] == nil {
			s.bySHA256[f.SHA256] = make(map[string]struct{})
		}
		s.bySHA256[f.SHA256][ih] = struct{}{}
	}
	s.saveLocked()
	s.mu.Unlock()
	return nil
}

// RegisterLocalFile records that this node holds a verified local copy of sha256Hex at localPath.
func (s *ContentStore) RegisterLocalFile(sha256Hex, localPath string, length int64) error {
	h, err := NormalizeSHA256(sha256Hex)
	if err != nil {
		return err
	}
	cleaned := filepath.Clean(localPath)
	var modNano int64
	if fi, statErr := os.Stat(cleaned); statErr == nil && !fi.IsDir() {
		modNano = fi.ModTime().UnixNano()
		if length <= 0 {
			length = fi.Size()
		}
	}
	s.mu.Lock()
	s.localFiles[h] = localFileRecord{
		SHA256:          h,
		LocalPath:       cleaned,
		Length:          length,
		ModTimeUnixNano: modNano,
	}
	s.saveLocked()
	s.mu.Unlock()
	return nil
}

// ResolveLocalFile verifies the local file for sha256Hex still exists with matching size.
// If the file's modification time changed, it re-verifies SHA-256 to prevent serving tampered same-size files.
func (s *ContentStore) ResolveLocalFile(sha256Hex string) (string, int64, bool) {
	h, err := NormalizeSHA256(sha256Hex)
	if err != nil {
		return "", 0, false
	}
	s.mu.RLock()
	rec, ok := s.localFiles[h]
	s.mu.RUnlock()
	if !ok {
		return "", 0, false
	}
	fi, statErr := os.Stat(rec.LocalPath)
	if statErr != nil || fi.IsDir() || (rec.Length > 0 && fi.Size() != rec.Length) {
		return "", 0, false
	}
	curMod := fi.ModTime().UnixNano()
	if rec.ModTimeUnixNano != 0 && curMod != rec.ModTimeUnixNano {
		hr, hashErr := ComputeFileHash(context.Background(), rec.LocalPath, false)
		if hashErr != nil || !strings.EqualFold(hr.SHA256, h) {
			return "", 0, false
		}
		// Hash still matches: update recorded mtime
		s.mu.Lock()
		if cur, exists := s.localFiles[h]; exists {
			cur.ModTimeUnixNano = curMod
			s.localFiles[h] = cur
		}
		s.mu.Unlock()
	}
	return rec.LocalPath, fi.Size(), true
}

func buildContentURL(baseURL, sha256Hex string, signQuery func(string) string) string {
	u := strings.TrimRight(baseURL, "/") + "/api/accel/content/" + sha256Hex
	if signQuery != nil {
		if q := signQuery(sha256Hex); q != "" {
			u += "?" + q
		}
	}
	return u
}

// LookupByInfoHash returns a copy of the ContentManifest for infoHash, enriched with any
// locally hosted content-addressed WebSeed URL (signed via signQuery instead of global admin token).
func (s *ContentStore) LookupByInfoHash(infoHash, selfBaseURL string, signQuery func(string) string) (*ContentManifest, bool) {
	ih, err := NormalizeInfoHash(infoHash)
	if err != nil {
		return nil, false
	}
	s.mu.RLock()
	m, ok := s.manifests[ih]
	if !ok {
		s.mu.RUnlock()
		return nil, false
	}
	cp := *m
	cp.Files = append([]ContentFileEntry(nil), m.Files...)
	now := time.Now().Unix()
	cp.Sources = make([]ContentSource, 0, len(m.Sources)+1)
	seenURL := make(map[string]struct{})
	for _, src := range m.Sources {
		if src.ExpiresAt > 0 && now >= src.ExpiresAt {
			continue
		}
		seenURL[src.URL] = struct{}{}
		cp.Sources = append(cp.Sources, src)
	}
	s.mu.RUnlock()

	// If this node locally hosts the single-file torrent content, synthesize a signed content-addressed WebSeed URL.
	if selfBaseURL != "" && len(cp.Files) == 1 {
		f := cp.Files[0]
		if _, size, exists := s.ResolveLocalFile(f.SHA256); exists {
			u := buildContentURL(selfBaseURL, f.SHA256, signQuery)
			if _, dup := seenURL[u]; !dup {
				cp.Sources = append(cp.Sources, ContentSource{
					Kind:     "webseed",
					URL:      u,
					Size:     size,
					InfoHash: ih,
					Tier:     "standard",
				})
			}
		}
	}

	return &cp, true
}

// LookupBySHA256 returns all available sources for a file matching sha256Hex (and optional size > 0).
func (s *ContentStore) LookupBySHA256(sha256Hex string, size int64, selfBaseURL string, signQuery func(string) string) ([]ContentSource, bool) {
	h, err := NormalizeSHA256(sha256Hex)
	if err != nil {
		return nil, false
	}
	var out []ContentSource
	seenURL := make(map[string]struct{})

	if selfBaseURL != "" {
		if _, localSize, exists := s.ResolveLocalFile(h); exists && (size <= 0 || localSize == size) {
			u := buildContentURL(selfBaseURL, h, signQuery)
			seenURL[u] = struct{}{}
			out = append(out, ContentSource{
				Kind: "seedbox",
				URL:  u,
				Size: localSize,
				Tier: "standard",
			})
		}
	}

	s.mu.RLock()
	ihSet := s.bySHA256[h]
	now := time.Now().Unix()
	for ih := range ihSet {
		m := s.manifests[ih]
		if m == nil {
			continue
		}
		for _, src := range m.Sources {
			if src.ExpiresAt > 0 && now >= src.ExpiresAt {
				continue
			}
			if size > 0 && src.Size > 0 && src.Size != size {
				continue
			}
			if _, dup := seenURL[src.URL]; !dup {
				seenURL[src.URL] = struct{}{}
				out = append(out, src)
			}
		}
	}
	s.mu.RUnlock()

	return out, len(out) > 0
}

func (s *ContentStore) load() {
	data, err := os.ReadFile(s.indexPath)
	if err != nil {
		return
	}
	var p persistedContentIndex
	if err := json.Unmarshal(data, &p); err != nil {
		return
	}
	for ih, m := range p.Manifests {
		if m == nil {
			continue
		}
		s.manifests[ih] = m
		for _, f := range m.Files {
			if s.bySHA256[f.SHA256] == nil {
				s.bySHA256[f.SHA256] = make(map[string]struct{})
			}
			s.bySHA256[f.SHA256][ih] = struct{}{}
		}
	}
	for h, rec := range p.LocalFiles {
		s.localFiles[h] = rec
	}
}

func (s *ContentStore) saveLocked() {
	data, err := json.MarshalIndent(persistedContentIndex{
		Manifests:  s.manifests,
		LocalFiles: s.localFiles,
	}, "", "  ")
	if err != nil {
		return
	}
	tmp := s.indexPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, s.indexPath)
}
