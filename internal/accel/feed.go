package accel

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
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
	ErrInvalidSignature = errors.New("invalid ed25519 signature")
	ErrFeedExpired      = errors.New("resource feed expired")
	ErrFeedReplay       = errors.New("resource feed sequence is stale or replayed")
	ErrTokenExpired     = errors.New("entitlement token expired")
	ErrInvalidToken     = errors.New("invalid entitlement token")
)

type FeedResource struct {
	Kind     string `json:"kind"`               // webseed, tracker, edge, http-mirror
	URL      string `json:"url"`
	TTL      int64  `json:"ttl,omitempty"`      // seconds
	Tier     string `json:"tier,omitempty"`     // standard, priority
	Priority int    `json:"priority,omitempty"` // higher = preferred
}

type ResourceFeed struct {
	Version   int            `json:"version"`
	TaskKey   string         `json:"taskKey"`
	Sequence  uint64         `json:"sequence"`
	Nonce     string         `json:"nonce"`
	IssuedAt  int64          `json:"issuedAt"`
	ExpiresAt int64          `json:"expiresAt"`
	Tier      string         `json:"tier"`
	Resources []FeedResource `json:"resources"`
	Signature string         `json:"signature"` // "ed25519:<base64>"
}

type canonicalFeedPayload struct {
	Version   int            `json:"version"`
	TaskKey   string         `json:"taskKey"`
	Sequence  uint64         `json:"sequence"`
	Nonce     string         `json:"nonce"`
	IssuedAt  int64          `json:"issuedAt"`
	ExpiresAt int64          `json:"expiresAt"`
	Tier      string         `json:"tier"`
	Resources []FeedResource `json:"resources"`
}

type EntitlementClaims struct {
	Sub      string   `json:"sub"`
	Tier     string   `json:"tier"`     // standard, priority
	Features []string `json:"features"` // feed, webseed, edge, priority
	Iat      int64    `json:"iat"`
	Exp      int64    `json:"exp"`
}

// FeedAuthority manages the server-side Ed25519 keypair, signs ResourceFeeds with
// monotonic sequence numbers, and issues/verifies short-lived Entitlement tokens.
type FeedAuthority struct {
	mu      sync.Mutex
	privKey ed25519.PrivateKey
	pubKey  ed25519.PublicKey
	seqs    map[string]uint64
}

func NewFeedAuthority(stateDir string) (*FeedAuthority, error) {
	dir := filepath.Join(stateDir, "accel")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create accel dir: %w", err)
	}
	keyPath := filepath.Join(dir, "feed_ed25519.key")

	var priv ed25519.PrivateKey
	if raw, err := os.ReadFile(keyPath); err == nil {
		decoded, decErr := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
		if decErr == nil && len(decoded) == ed25519.PrivateKeySize {
			priv = ed25519.PrivateKey(decoded)
		}
	}
	if len(priv) != ed25519.PrivateKeySize {
		_, genPriv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("generate ed25519 key: %w", err)
		}
		priv = genPriv
		encoded := base64.StdEncoding.EncodeToString(priv)
		tmp := keyPath + ".tmp"
		if err := os.WriteFile(tmp, []byte(encoded+"\n"), 0o600); err != nil {
			return nil, err
		}
		if err := os.Rename(tmp, keyPath); err != nil {
			return nil, err
		}
	}

	pub := priv.Public().(ed25519.PublicKey)
	return &FeedAuthority{
		privKey: priv,
		pubKey:  pub,
		seqs:    make(map[string]uint64),
	}, nil
}

func (a *FeedAuthority) PublicKey() ed25519.PublicKey {
	return a.pubKey
}

func (a *FeedAuthority) PublicKeyBase64() string {
	return base64.StdEncoding.EncodeToString(a.pubKey)
}

func ParsePublicKeyBase64(b64 string) (ed25519.PublicKey, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid ed25519 public key")
	}
	return ed25519.PublicKey(raw), nil
}

func canonicalBytes(f *ResourceFeed) ([]byte, error) {
	res := f.Resources
	if res == nil {
		res = []FeedResource{}
	}
	return json.Marshal(canonicalFeedPayload{
		Version:   f.Version,
		TaskKey:   f.TaskKey,
		Sequence:  f.Sequence,
		Nonce:     f.Nonce,
		IssuedAt:  f.IssuedAt,
		ExpiresAt: f.ExpiresAt,
		Tier:      f.Tier,
		Resources: res,
	})
}

// SignFeed builds and signs a ResourceFeed with a monotonic sequence number and random nonce.
func (a *FeedAuthority) SignFeed(taskKey, tier string, resources []FeedResource, ttl time.Duration) (*ResourceFeed, error) {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if tier == "" {
		tier = "standard"
	}
	nonceBytes := make([]byte, 8)
	_, _ = rand.Read(nonceBytes)

	now := time.Now().Unix()
	a.mu.Lock()
	a.seqs[taskKey]++
	seq := a.seqs[taskKey]
	a.mu.Unlock()

	if resources == nil {
		resources = []FeedResource{}
	}
	feed := &ResourceFeed{
		Version:   1,
		TaskKey:   taskKey,
		Sequence:  seq,
		Nonce:     hex.EncodeToString(nonceBytes),
		IssuedAt:  now,
		ExpiresAt: now + int64(ttl.Seconds()),
		Tier:      tier,
		Resources: resources,
	}
	payload, err := canonicalBytes(feed)
	if err != nil {
		return nil, err
	}
	sig := ed25519.Sign(a.privKey, payload)
	feed.Signature = "ed25519:" + base64.StdEncoding.EncodeToString(sig)
	return feed, nil
}

// VerifyFeed verifies the Ed25519 signature, expiration, and monotonic sequence of a ResourceFeed.
func VerifyFeed(feed *ResourceFeed, pubKey ed25519.PublicKey, now int64, lastSeq uint64) error {
	if feed == nil || len(pubKey) != ed25519.PublicKeySize {
		return ErrInvalidSignature
	}
	if feed.Version != 1 {
		return fmt.Errorf("unsupported feed version %d", feed.Version)
	}
	if feed.ExpiresAt <= now {
		return ErrFeedExpired
	}
	if feed.Sequence <= lastSeq {
		return ErrFeedReplay
	}
	if !strings.HasPrefix(feed.Signature, "ed25519:") {
		return ErrInvalidSignature
	}
	sigRaw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(feed.Signature, "ed25519:"))
	if err != nil || len(sigRaw) != ed25519.SignatureSize {
		return ErrInvalidSignature
	}
	payload, err := canonicalBytes(feed)
	if err != nil {
		return err
	}
	if !ed25519.Verify(pubKey, payload, sigRaw) {
		return ErrInvalidSignature
	}
	return nil
}

// IssueEntitlement mints a short-lived Ed25519-signed entitlement token.
// Tier and features are determined strictly server-side.
func (a *FeedAuthority) IssueEntitlement(sub, tier string, ttl time.Duration) (string, EntitlementClaims, error) {
	if sub == "" {
		sub = "anonymous"
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	features := []string{"feed", "webseed"}
	if tier == "priority" {
		features = append(features, "edge", "priority")
	} else {
		tier = "standard"
	}
	now := time.Now().Unix()
	claims := EntitlementClaims{
		Sub:      sub,
		Tier:     tier,
		Features: features,
		Iat:      now,
		Exp:      now + int64(ttl.Seconds()),
	}
	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		return "", EntitlementClaims{}, err
	}
	sig := ed25519.Sign(a.privKey, claimsJSON)
	token := base64.RawURLEncoding.EncodeToString(claimsJSON) + "." + base64.RawURLEncoding.EncodeToString(sig)
	return token, claims, nil
}

// VerifyEntitlement validates an Ed25519-signed entitlement token and checks expiration.
func (a *FeedAuthority) VerifyEntitlement(token string, now int64) (*EntitlementClaims, error) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 2 {
		return nil, ErrInvalidToken
	}
	claimsJSON, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, ErrInvalidToken
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil, ErrInvalidToken
	}
	if !ed25519.Verify(a.pubKey, claimsJSON, sig) {
		return nil, ErrInvalidSignature
	}
	var claims EntitlementClaims
	if err := json.Unmarshal(claimsJSON, &claims); err != nil {
		return nil, ErrInvalidToken
	}
	if claims.Exp <= now {
		return nil, ErrTokenExpired
	}
	return &claims, nil
}
