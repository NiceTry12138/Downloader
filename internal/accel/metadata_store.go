package accel

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/anacrolix/torrent/metainfo"
)

const MaxMetadataBytes = 16 * 1024 * 1024 // 16 MiB

var (
	ErrInvalidInfoHash  = errors.New("invalid infohash (expected 40-char hex)")
	ErrInfoHashMismatch = errors.New("torrent infohash does not match requested infohash")
	ErrMetadataNotFound = errors.New("metadata not found")
	ErrMetadataTooLarge = errors.New("metadata exceeds maximum allowed size")
)

// MetadataStore persists SHA-1-verified .torrent files on disk for the OCP-01 Metadata Registry.
type MetadataStore struct {
	mu  sync.RWMutex
	dir string
}

func NewMetadataStore(stateDir string) (*MetadataStore, error) {
	dir := filepath.Join(stateDir, "accel", "metadata")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create accel metadata dir: %w", err)
	}
	return &MetadataStore{dir: dir}, nil
}

func NormalizeInfoHash(infoHash string) (string, error) {
	h := strings.ToLower(strings.TrimSpace(infoHash))
	if len(h) != 40 {
		return "", ErrInvalidInfoHash
	}
	if _, err := hex.DecodeString(h); err != nil {
		return "", ErrInvalidInfoHash
	}
	return h, nil
}

func (s *MetadataStore) filePath(infoHash string) string {
	return filepath.Join(s.dir, infoHash+".torrent")
}

// Exists checks whether a .torrent record exists for infoHash.
func (s *MetadataStore) Exists(infoHash string) bool {
	h, err := NormalizeInfoHash(infoHash)
	if err != nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, statErr := os.Stat(s.filePath(h))
	return statErr == nil
}

// Get reads the raw bencoded .torrent bytes for infoHash.
func (s *MetadataStore) Get(infoHash string) ([]byte, error) {
	h, err := NormalizeInfoHash(infoHash)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	data, err := os.ReadFile(s.filePath(h))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrMetadataNotFound
		}
		return nil, err
	}
	return data, nil
}

// Put validates raw bencoded .torrent bytes against infoHash and atomically stores them.
func (s *MetadataStore) Put(infoHash string, raw []byte) error {
	h, err := NormalizeInfoHash(infoHash)
	if err != nil {
		return err
	}
	if len(raw) == 0 || len(raw) > MaxMetadataBytes {
		return ErrMetadataTooLarge
	}
	mi, err := metainfo.Load(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("invalid torrent payload: %w", err)
	}
	if !strings.EqualFold(mi.HashInfoBytes().HexString(), h) {
		return ErrInfoHashMismatch
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.filePath(h)
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}
