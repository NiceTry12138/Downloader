package accel

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// EdgeNode describes a Relay/Seedbox node participating in an OCP-04 EdgePool.
type EdgeNode struct {
	ID            string   `json:"id"`
	BaseURL       string   `json:"baseUrl"`
	Token         string   `json:"token,omitempty"`
	ContentHashes []string `json:"contentHashes,omitempty"`
	CapacityBytes int64    `json:"capacityBytes,omitempty"`
	FreeBytes     int64    `json:"freeBytes,omitempty"`
	LatencyMs     int64    `json:"latencyMs,omitempty"`
	ErrorCount    int      `json:"errorCount,omitempty"`
	Healthy       bool     `json:"healthy"`
	Tier          string   `json:"tier,omitempty"` // standard, priority
	LastHeartbeat int64    `json:"lastHeartbeat"`
}

// EdgePool tracks multiple Relay/Seedbox nodes, health scores, and content availability
// for latency-aware selection and automatic failover.
type EdgePool struct {
	mu           sync.RWMutex
	nodes        map[string]*EdgeNode
	byContentSHA map[string]map[string]struct{} // sha256 -> set of nodeIDs
	httpClient   *http.Client
}

func NewEdgePool() *EdgePool {
	return &EdgePool{
		nodes:        make(map[string]*EdgeNode),
		byContentSHA: make(map[string]map[string]struct{}),
		httpClient:   &http.Client{Timeout: 3 * time.Second},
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
	if node.Tier == "" {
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

	// Remove old hash mappings for this node before re-indexing
	if old, exists := p.nodes[node.ID]; exists {
		for _, h := range old.ContentHashes {
			if set := p.byContentSHA[h]; set != nil {
				delete(set, node.ID)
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
	}
	p.mu.Unlock()
}

// SelectNodesForContent returns healthy EdgeNodes holding sha256Hex, ordered by lowest latency.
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
		out = append(out, *n)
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
