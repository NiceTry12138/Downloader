package accel

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// Client talks to a remote OCP-01/OCP-02 Control Plane (Metadata Registry + Content Index).
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
	timeout    time.Duration
}

func NewClient(baseURL, token string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		token:   strings.TrimSpace(token),
		httpClient: &http.Client{
			Timeout: timeout + time.Second,
		},
		timeout: timeout,
	}
}

// Name implements engine.MetadataProvider.
func (c *Client) Name() string {
	return "registry"
}

func (c *Client) setAuth(req *http.Request) {
	req.Header.Set("User-Agent", "Mozilla/5.0 Downloader-OCP/1.0")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
}

// Lookup implements engine.MetadataProvider by fetching and SHA-1-verifying a .torrent from the Registry.
func (c *Client) Lookup(ctx context.Context, infoHashHex string) (*metainfo.MetaInfo, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("accel URL not configured")
	}
	h, err := NormalizeInfoHash(infoHashHex)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/accel/metadata/%s", c.baseURL, h)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	c.setAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, MaxMetadataBytes+1))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("registry HTTP %d", resp.StatusCode)
	}
	if len(data) > MaxMetadataBytes {
		return nil, ErrMetadataTooLarge
	}
	mi, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(mi.HashInfoBytes().HexString(), h) {
		return nil, ErrInfoHashMismatch
	}
	return mi, nil
}

// PublishMetadata uploads a resolved .torrent to the OCP-01 Metadata Registry.
func (c *Client) PublishMetadata(ctx context.Context, infoHashHex string, mi *metainfo.MetaInfo) error {
	if c.baseURL == "" || mi == nil {
		return nil
	}
	h, err := NormalizeInfoHash(infoHashHex)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/accel/metadata/%s", c.baseURL, h)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, endpoint, &buf)
	if err != nil {
		return err
	}
	c.setAuth(req)
	req.Header.Set("Content-Type", "application/x-bittorrent")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("publish metadata HTTP %d", resp.StatusCode)
	}
	return nil
}

// AnnounceContent publishes a ContentManifest to the OCP-02 Content Index.
func (c *Client) AnnounceContent(ctx context.Context, m ContentManifest) error {
	if c.baseURL == "" {
		return nil
	}
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/accel/index/announce", c.baseURL)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	c.setAuth(req)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("announce content HTTP %d", resp.StatusCode)
	}
	return nil
}

// LookupByInfoHash queries the OCP-02 Content Index for sources matching infoHashHex.
func (c *Client) LookupByInfoHash(ctx context.Context, infoHashHex string) (*ContentManifest, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("accel URL not configured")
	}
	h, err := NormalizeInfoHash(infoHashHex)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/accel/index/lookup?infohash=%s", c.baseURL, url.QueryEscape(h))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	c.setAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrContentNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("index lookup HTTP %d", resp.StatusCode)
	}
	var m ContentManifest
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4*1024*1024)).Decode(&m); err != nil {
		return nil, err
	}
	if !strings.EqualFold(strings.TrimSpace(m.InfoHash), h) {
		return nil, ErrInfoHashMismatch
	}
	return &m, nil
}

// FetchPublicKey retrieves the Control Plane's Ed25519 public key for verifying ResourceFeeds.
func (c *Client) FetchPublicKey(ctx context.Context) (ed25519.PublicKey, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("accel URL not configured")
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, c.baseURL+"/api/accel/feed/pubkey", nil)
	if err != nil {
		return nil, err
	}
	c.setAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("pubkey HTTP %d", resp.StatusCode)
	}
	var out struct {
		PublicKey string `json:"publicKey"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&out); err != nil {
		return nil, err
	}
	return ParsePublicKeyBase64(out.PublicKey)
}

// RefreshEntitlement requests a fresh server-signed entitlement token.
func (c *Client) RefreshEntitlement(ctx context.Context, sub string) (string, EntitlementClaims, error) {
	if c.baseURL == "" {
		return "", EntitlementClaims{}, fmt.Errorf("accel URL not configured")
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	body, _ := json.Marshal(map[string]string{"sub": sub})
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/api/accel/entitlement/refresh", bytes.NewReader(body))
	if err != nil {
		return "", EntitlementClaims{}, err
	}
	c.setAuth(req)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", EntitlementClaims{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", EntitlementClaims{}, fmt.Errorf("entitlement refresh HTTP %d", resp.StatusCode)
	}
	var out struct {
		Token  string            `json:"token"`
		Claims EntitlementClaims `json:"claims"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&out); err != nil {
		return "", EntitlementClaims{}, err
	}
	return out.Token, out.Claims, nil
}

// FetchFeed retrieves a signed ResourceFeed for taskKey and strictly verifies its Ed25519
// signature, expiration, and monotonic sequence (> lastSeq).
func (c *Client) FetchFeed(ctx context.Context, taskKey, entitlementToken string, pubKey ed25519.PublicKey, lastSeq uint64) (*ResourceFeed, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("accel URL not configured")
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/api/accel/feed/%s", c.baseURL, url.PathEscape(taskKey))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	c.setAuth(req)
	if entitlementToken != "" {
		req.Header.Set("X-Entitlement-Token", entitlementToken)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("feed HTTP %d", resp.StatusCode)
	}
	var feed ResourceFeed
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2*1024*1024)).Decode(&feed); err != nil {
		return nil, err
	}
	if err := VerifyFeed(&feed, taskKey, pubKey, time.Now().Unix(), lastSeq); err != nil {
		return nil, err
	}
	return &feed, nil
}

// RegisterEdge registers or refreshes an EdgeNode in the Control Plane EdgePool.
func (c *Client) RegisterEdge(ctx context.Context, node EdgeNode) error {
	return c.RegisterEdgeWithAdminToken(ctx, node, "")
}

// RegisterEdgeWithAdminToken registers an EdgeNode with an optional X-Edge-Token header.
func (c *Client) RegisterEdgeWithAdminToken(ctx context.Context, node EdgeNode, edgeAdminToken string) error {
	if c.baseURL == "" {
		return fmt.Errorf("accel URL not configured")
	}
	body, err := json.Marshal(node)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/api/accel/edges/register", bytes.NewReader(body))
	if err != nil {
		return err
	}
	c.setAuth(req)
	if edgeAdminToken != "" {
		req.Header.Set("X-Edge-Token", edgeAdminToken)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("register edge HTTP %d", resp.StatusCode)
	}
	return nil
}
