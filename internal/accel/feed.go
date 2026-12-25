package accel

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	MaxFeedResources = 64
	MaxFeedTTLSecs   = 86400 // 24 hours
)

var (
	ErrInvalidSignature = errors.New("invalid ed25519 signature")
	ErrFeedExpired      = errors.New("resource feed expired")
	ErrFeedReplay       = errors.New("resource feed sequence is stale or replayed")
	ErrTaskKeyMismatch  = errors.New("resource feed taskKey does not match requested task")
	ErrInvalidResource  = errors.New("resource feed contains invalid resource entry")
	ErrTokenExpired     = errors.New("entitlement token expired")
	ErrInvalidToken     = errors.New("invalid entitlement token")
)

type FeedResource struct {
	Kind     string `json:"kind"` // webseed, tracker, edge, http-mirror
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

// FeedAuthority manages the server-side Ed25519 keypair, an independent content-URL HMAC key,
// persistent monotonic feed sequences, and short-lived Entitlement tokens.
type FeedAuthority struct {
	mu         sync.Mutex
	privKey    ed25519.PrivateKey
	pubKey     ed25519.PublicKey
	contentKey []byte
	seqPath    string
	seqs       map[string]uint64
}

func NewFeedAuthority(stateDir string) (*FeedAuthority, error) {
	dir := filepath.Join(stateDir, "accel")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create accel dir: %w", err)
	}

	// 1. Load or generate Ed25519 keypair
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

	// 2. Load or generate dedicated 32-byte HMAC key for short-lived content URLs
	//    (strictly separated from the global API management token).
	contentKeyPath := filepath.Join(dir, "content_signing.key")
	var contentKey []byte
	if raw, err := os.ReadFile(contentKeyPath); err == nil {
		decoded, decErr := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
		if decErr == nil && len(decoded) == 32 {
			contentKey = decoded
		}
	}
	if len(contentKey) != 32 {
		contentKey = make([]byte, 32)
		if _, err := rand.Read(contentKey); err != nil {
			return nil, fmt.Errorf("generate content key: %w", err)
		}
		tmp := contentKeyPath + ".tmp"
		if err := os.WriteFile(tmp, []byte(base64.StdEncoding.EncodeToString(contentKey)+"\n"), 0o600); err != nil {
			return nil, err
		}
		if err := os.Rename(tmp, contentKeyPath); err != nil {
			return nil, err
		}
	}

	// 3. Load persisted monotonic feed sequence numbers
	seqPath := filepath.Join(dir, "feed_seqs.json")
	seqs := make(map[string]uint64)
	if raw, err := os.ReadFile(seqPath); err == nil {
		_ = json.Unmarshal(raw, &seqs)
	}

	pub := priv.Public().(ed25519.PublicKey)
	return &FeedAuthority{
		privKey:    priv,
		pubKey:     pub,
		contentKey: contentKey,
		seqPath:    seqPath,
		seqs:       seqs,
	}, nil
}

func (a *FeedAuthority) PublicKey() ed25519.PublicKey {
	return a.pubKey
}

func (a *FeedAuthority) PublicKeyBase64() string {
	return base64.StdEncoding.EncodeToString(a.pubKey)
}

// SetContentSigningKey overrides the content-URL HMAC key using SHA-256(secret)
// so a Control Plane and multiple Edge nodes can share a single content-signing secret
// without sharing management auth tokens.
func (a *FeedAuthority) SetContentSigningKey(secret string) {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return
	}
	sum := sha256.Sum256([]byte(secret))
	a.mu.Lock()
	a.contentKey = sum[:]
	a.mu.Unlock()
}

func ParsePublicKeyBase64(b64 string) (ed25519.PublicKey, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid ed25519 public key")
	}
	return ed25519.PublicKey(raw), nil
}

// SignContentQuery produces URL query parameters (exp, nonce, sig) scoped strictly to reading sha256Hex.
func (a *FeedAuthority) SignContentQuery(sha256Hex string, ttl time.Duration) string {
	norm, err := NormalizeSHA256(sha256Hex)
	if err != nil {
		return ""
	}
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	exp := time.Now().Unix() + int64(ttl.Seconds())
	nonceBytes := make([]byte, 8)
	_, _ = rand.Read(nonceBytes)
	nonce := hex.EncodeToString(nonceBytes)

	sig := a.computeContentMAC(norm, exp, nonce)
	q := url.Values{}
	q.Set("exp", strconv.FormatInt(exp, 10))
	q.Set("nonce", nonce)
	q.Set("sig", sig)
	return q.Encode()
}

// VerifyContentQuery verifies a short-lived signed content URL for sha256Hex.
func (a *FeedAuthority) VerifyContentQuery(sha256Hex string, q url.Values, now int64) error {
	norm, err := NormalizeSHA256(sha256Hex)
	if err != nil {
		return err
	}
	expStr := strings.TrimSpace(q.Get("exp"))
	nonce := strings.TrimSpace(q.Get("nonce"))
	sig := strings.TrimSpace(q.Get("sig"))
	if expStr == "" || nonce == "" || sig == "" {
		return ErrInvalidSignature
	}
	exp, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil {
		return ErrInvalidSignature
	}
	if exp <= now {
		return ErrTokenExpired
	}
	want := a.computeContentMAC(norm, exp, nonce)
	if !hmac.Equal([]byte(sig), []byte(want)) {
		return ErrInvalidSignature
	}
	return nil
}

func (a *FeedAuthority) computeContentMAC(sha256Hex string, exp int64, nonce string) string {
	a.mu.Lock()
	key := a.contentKey
	a.mu.Unlock()
	mac := hmac.New(sha256.New, key)
	_, _ = fmt.Fprintf(mac, "content:%s:%d:%s", sha256Hex, exp, nonce)
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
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

func (a *FeedAuthority) saveSeqsLocked() {
	if a.seqPath == "" {
		return
	}
	data, err := json.Marshal(a.seqs)
	if err != nil {
		return
	}
	tmp := a.seqPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, a.seqPath)
}

// SignFeed builds and signs a ResourceFeed with a persistent monotonic sequence number and random nonce.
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
	a.saveSeqsLocked()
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

// VerifyFeed verifies the Ed25519 signature, taskKey binding, expiration, monotonic sequence,
// and resource sanity (scheme, count, TTL bounds).
func VerifyFeed(feed *ResourceFeed, expectedTaskKey string, pubKey ed25519.PublicKey, now int64, lastSeq uint64) error {
	if feed == nil || len(pubKey) != ed25519.PublicKeySize {
		return ErrInvalidSignature
	}
	if feed.Version != 1 {
		return fmt.Errorf("unsupported feed version %d", feed.Version)
	}
	if expectedTaskKey != "" && feed.TaskKey != expectedTaskKey {
		return ErrTaskKeyMismatch
	}
	if feed.ExpiresAt <= now {
		return ErrFeedExpired
	}
	if feed.Sequence <= lastSeq {
		return ErrFeedReplay
	}
	if len(feed.Resources) > MaxFeedResources {
		return ErrInvalidResource
	}
	for _, r := range feed.Resources {
		if r.TTL < 0 || r.TTL > MaxFeedTTLSecs {
			return ErrInvalidResource
		}
		u := strings.TrimSpace(r.URL)
		switch strings.ToLower(strings.TrimSpace(r.Kind)) {
		case "tracker":
			if !strings.HasPrefix(u, "udp://") && !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
				return ErrInvalidResource
			}
		case "webseed", "edge", "http-mirror", "":
			if !isHTTPURL(u) {
				return ErrInvalidResource
			}
		default:
			return ErrInvalidResource
		}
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
