package accel

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// EdgeNode describes a Relay/Seedbox node participating in an OCP-04 EdgePool.
type EdgeNode struct {
	ID            string   `json:"id"`
	BaseURL       string   `json:"baseUrl"`
	Token         string   `json:"token,omitempty"` // Private server-to-edge health token; never exposed to clients
	ContentHashes []string `json:"contentHashes,omitempty"`
	CapacityBytes int64    `json:"capacityBytes,omitempty"`
	FreeBytes     int64    `json:"freeBytes,omitempty"`
	LatencyMs     int64    `json:"latencyMs,omitempty"`
	ErrorCount    int      `json:"errorCount,omitempty"`
	Healthy       bool     `json:"healthy"`
	Tier          string   `json:"tier,omitempty"` // standard, priority (assigned by server policy)
	LastHeartbeat int64    `json:"lastHeartbeat"`
}

// EdgePool tracks multiple Relay/Seedbox nodes with persistence, background health probing,
// heartbeat expiry, latency-aware selection, and automatic failover.
type EdgePool struct {
	mu           sync.RWMutex
	statePath    string
	nodes        map[string]*EdgeNode
	byContentSHA map[string]map[string]struct{} // sha256 -> set of nodeIDs
	httpClient   *http.Client
}

func NewEdgePool(stateDir string) *EdgePool {
	p := &EdgePool{
		nodes:        make(map[string]*EdgeNode),
		byContentSHA: make(map[string]map[string]struct{}),
		httpClient:   &http.Client{Timeout: 3 * time.Second},
	}
	if stateDir != "" {
		dir := filepath.Join(stateDir, "accel")
		_ = os.MkdirAll(dir, 0o755)
		p.statePath = filepath.Join(dir, "edges.json")
		p.load()
	}
	return p
}

// StartHealthLoop periodically probes registered nodes and degrades nodes whose heartbeat expired.
func (p *EdgePool) StartHealthLoop(ctx context.Context, probeInterval, heartbeatTTL time.Duration) {
	if probeInterval <= 0 {
		probeInterval = 30 * time.Second
	}
	if heartbeatTTL <= 0 {
		heartbeatTTL = 5 * time.Minute
	}
	go func() {
		ticker := time.NewTicker(probeInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.CheckAll(ctx, heartbeatTTL)
			}
		}
	}()
}

// CheckAll expires stale heartbeats and probes every registered node's /api/health endpoint.
func (p *EdgePool) CheckAll(ctx context.Context, heartbeatTTL time.Duration) {
	p.mu.RLock()
	ids := make([]string, 0, len(p.nodes))
	for id := range p.nodes {
		ids = append(ids, id)
	}
	p.mu.RUnlock()

	now := time.Now().Unix()
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if heartbeatTTL > 0 {
			p.mu.Lock()
			if n, ok := p.nodes[id]; ok && n.LastHeartbeat > 0 && now-n.LastHeartbeat > int64(heartbeatTTL.Seconds()) {
				n.Healthy = false
			}
			p.mu.Unlock()
		}
		_, _ = p.ProbeHealth(ctx, id)
	}
}

// Register adds or updates an EdgeNode heartbeat and its advertised content hashes.
func (p *EdgePool) Register(node EdgeNode) error {
	node.ID = strings.TrimSpace(node.ID)
	node.BaseURL = strings.TrimRight(strings.TrimSpace(node.BaseURL), "/")
	if node.ID == "" {
		return fmt.Errorf("edge node id is required")
	}
	if !isHTTPURL(node.BaseURL) {
		return fmt.Errorf("edge node baseUrl must be http:// or https://")
	}
	if node.Tier != "priority" {
		node.Tier = "standard"
	}

	var cleanHashes []string
	for _, h := range node.ContentHashes {
		if norm, err := NormalizeSHA256(h); err == nil {
			cleanHashes = append(cleanHashes, norm)
		}
	}
	node.ContentHashes = cleanHashes
	node.LastHeartbeat = time.Now().Unix()
	node.Healthy = true
	node.ErrorCount = 0

	p.mu.Lock()
	defer p.mu.Unlock()

	if old, exists := p.nodes[node.ID]; exists {
		for _, h := range old.ContentHashes {
			if set := p.byContentSHA[h]; set != nil {
				delete(set, node.ID)
				if len(set) == 0 {
					delete(p.byContentSHA, h)
				}
			}
		}
		if node.LatencyMs == 0 && old.LatencyMs > 0 {
			node.LatencyMs = old.LatencyMs
		}
	}

	cp := node
	p.nodes[node.ID] = &cp
	for _, h := range cp.ContentHashes {
		if p.byContentSHA[h] == nil {
			p.byContentSHA[h] = make(map[string]struct{})
		}
		p.byContentSHA[h][node.ID] = struct{}{}
	}
	p.saveLocked()
	return nil
}

// ProbeHealth checks GET <baseURL>/api/health on a node and updates its latency and health status.
func (p *EdgePool) ProbeHealth(ctx context.Context, nodeID string) (int64, error) {
	p.mu.RLock()
	node, ok := p.nodes[nodeID]
	if !ok {
		p.mu.RUnlock()
		return 0, fmt.Errorf("edge node %q not found", nodeID)
	}
	baseURL := node.BaseURL
	token := node.Token
	p.mu.RUnlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/health", nil)
	if err != nil {
		p.ReportFailure(nodeID)
		return 0, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	start := time.Now()
	resp, err := p.httpClient.Do(req)
	latency := time.Since(start).Milliseconds()
	if err != nil {
		p.ReportFailure(nodeID)
		return 0, err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		p.ReportFailure(nodeID)
		return latency, fmt.Errorf("health HTTP %d", resp.StatusCode)
	}

	p.mu.Lock()
	if cur, exists := p.nodes[nodeID]; exists {
		cur.Healthy = true
		cur.ErrorCount = 0
		cur.LatencyMs = latency
		cur.LastHeartbeat = time.Now().Unix()
		p.saveLocked()
	}
	p.mu.Unlock()
	return latency, nil
}

// ReportFailure increments a node's error count and marks it unhealthy for immediate failover.
func (p *EdgePool) ReportFailure(nodeID string) {
	p.mu.Lock()
	if cur, exists := p.nodes[nodeID]; exists {
		cur.ErrorCount++
		cur.Healthy = false
		p.saveLocked()
	}
	p.mu.Unlock()
}

// SelectNodesForContent returns healthy EdgeNodes holding sha256Hex, ordered by lowest latency.
// Returned copies have private Token fields stripped so they are never exposed to clients.
func (p *EdgePool) SelectNodesForContent(sha256Hex string, allowPriority bool) []EdgeNode {
	norm, err := NormalizeSHA256(sha256Hex)
	if err != nil {
		return nil
	}
	p.mu.RLock()
	idSet := p.byContentSHA[norm]
	out := make([]EdgeNode, 0, len(idSet))
	for id := range idSet {
		n := p.nodes[id]
		if n == nil || !n.Healthy {
			continue
		}
		if n.Tier == "priority" && !allowPriority {
			continue
		}
		cp := *n
		cp.Token = ""
		out = append(out, cp)
	}
	p.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].LatencyMs != out[j].LatencyMs {
			return out[i].LatencyMs < out[j].LatencyMs
		}
		if out[i].ErrorCount != out[j].ErrorCount {
			return out[i].ErrorCount < out[j].ErrorCount
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// ListNodes returns a sanitized snapshot of all registered EdgeNodes (tokens redacted).
func (p *EdgePool) ListNodes() []EdgeNode {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]EdgeNode, 0, len(p.nodes))
	for _, n := range p.nodes {
		cp := *n
		cp.Token = ""
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (p *EdgePool) load() {
	if p.statePath == "" {
		return
	}
	data, err := os.ReadFile(p.statePath)
	if err != nil {
		return
	}
	var nodes []EdgeNode
	if err := json.Unmarshal(data, &nodes); err != nil {
		return
	}
	for _, n := range nodes {
		cp := n
		p.nodes[cp.ID] = &cp
		for _, h := range cp.ContentHashes {
			if p.byContentSHA[h] == nil {
				p.byContentSHA[h] = make(map[string]struct{})
			}
			p.byContentSHA[h][cp.ID] = struct{}{}
		}
	}
}

func (p *EdgePool) saveLocked() {
	if p.statePath == "" {
		return
	}
	nodes := make([]EdgeNode, 0, len(p.nodes))
	for _, n := range p.nodes {
		nodes = append(nodes, *n)
	}
	data, err := json.MarshalIndent(nodes, "", "  ")
	if err != nil {
		return
	}
	tmp := p.statePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, p.statePath)
}
