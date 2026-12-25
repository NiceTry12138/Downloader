package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/NiceTry12138/Downloader/internal/api"
	"github.com/NiceTry12138/Downloader/internal/engine"
)

func main() {
	homeDir, _ := os.UserHomeDir()
	defaultDownloadDir := filepath.Join(homeDir, "Downloads", "Downloader")
	defaultStateDir := filepath.Join(homeDir, ".downloader")

	addrFlag := flag.String("addr", "127.0.0.1:0", "HTTP listen address (use 0.0.0.0:8787 for public relay server)")
	dirFlag := flag.String("dir", defaultDownloadDir, "Directory to save downloaded files")
	stateFlag := flag.String("state", defaultStateDir, "Directory for metadata cache and task state")
	tokenFlag := flag.String("token", "", "Optional auth token (recommended when running as public relay server)")
	edgeTokenFlag := flag.String("edge-token", "", "Optional admin token required for registering EdgePool nodes")
	contentKeyFlag := flag.String("content-key", "", "Optional shared HMAC secret for signing/verifying /api/accel/content URLs across Control Plane and Edge nodes")
	priorityTokensFlag := flag.String("priority-tokens", "", "Optional comma-separated Bearer tokens authorized for priority entitlement tier")
	maxUploadFlag := flag.Int("max-upload", 0, "Max BT upload rate in KB/s (0 = unlimited, e.g. 32 for 32 KB/s)")
	flag.Parse()

	eng, err := engine.NewEngine(*dirFlag, *stateFlag, *maxUploadFlag)
	if err != nil {
		log.Fatalf("engine init failed: %v", err)
	}
	defer eng.Close()

	srv := api.NewServer(eng)
	if *tokenFlag != "" {
		srv.SetAuthToken(*tokenFlag)
	}
	if *edgeTokenFlag != "" {
		srv.SetEdgeAdminToken(*edgeTokenFlag)
	}
	if *contentKeyFlag != "" {
		srv.SetContentSigningKey(*contentKeyFlag)
	}
	if *priorityTokensFlag != "" {
		srv.SetPriorityTokens(strings.Split(*priorityTokensFlag, ","))
	}

	ln, err := net.Listen("tcp", *addrFlag)
	if err != nil {
		log.Fatalf("listen %s failed: %v", *addrFlag, err)
	}
	baseURL := fmt.Sprintf("http://%s", ln.Addr().String())
	srv.SetBaseURL(baseURL)

	httpServer := &http.Server{
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Signal readiness to native macOS/Windows/Mobile wrapper
	fmt.Printf("READY_URL=%s\n", baseURL)
	_ = os.Stdout.Sync()

	errCh := make(chan error, 1)
	go func() {
		if serveErr := httpServer.Serve(ln); serveErr != nil && serveErr != http.ErrServerClosed {
			errCh <- serveErr
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigCh:
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	case serveErr := <-errCh:
		log.Fatalf("http server error: %v", serveErr)
	}
}
