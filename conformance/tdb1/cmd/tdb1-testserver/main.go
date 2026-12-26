// Command tdb1-testserver starts an ephemeral TreeDB backend with both an HTTP
// document service (treedb.dev/protocol/documentservice) and a TCP TDB1 v1.1
// native-wire server (treedb.dev/protocol/nativewire) for cross-language SDK
// integration tests.
//
// On readiness it prints exactly one JSON line to stdout:
//
//	{"http_url":"http://127.0.0.1:...","native_address":"127.0.0.1:..."}
//
// It shuts down cleanly on SIGINT, SIGTERM, or stdin EOF (when enabled).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/documentservice"
	"treedb.dev/protocol/nativewire"
)

type readyAnnouncement struct {
	HTTPURL       string `json:"http_url"`
	NativeAddress string `json:"native_address"`
}

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "tdb1-testserver: %v\n", err)
		os.Exit(1)
	}
}

func run(parent context.Context) (retErr error) {
	dirFlag := flag.String("dir", "", "TreeDB data directory (empty creates a temporary directory removed on exit)")
	httpAddr := flag.String("http-addr", "127.0.0.1:0", "HTTP document service listen address")
	nativeAddr := flag.String("native-addr", "127.0.0.1:0", "TDB1 TCP native-wire listen address")
	maxFrameSize := flag.Uint64("max-frame-size", 0, "optional TDB1 MaxFrameSize override in bytes (0 uses server default 64 MiB)")
	exitOnStdinEOF := flag.Bool("exit-on-stdin-eof", true, "shut down cleanly when stdin reaches EOF")
	flag.Parse()

	dir := *dirFlag
	cleanupDir := false
	if dir == "" {
		tmp, err := os.MkdirTemp("", "tdb1-testserver-*")
		if err != nil {
			return fmt.Errorf("create temp dir: %w", err)
		}
		dir = tmp
		cleanupDir = true
	}
	if cleanupDir {
		defer func() {
			if rmErr := os.RemoveAll(dir); rmErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("remove temp dir: %w", rmErr))
			}
		}()
	}

	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	backend, closeBackend, _, maintenance, err := treedb.OpenBackendWithCachedLeafLogStatsAndDeferredVectorBuildMaintenance(opts)
	if err != nil {
		return fmt.Errorf("open treedb backend: %w", err)
	}
	defer func() {
		if closeErr := closeBackend(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close treedb backend: %w", closeErr))
		}
	}()

	manager := collections.NewCollectionManager(backend)
	defer func() {
		if closeErr := manager.Close(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close collection manager: %w", closeErr))
		}
	}()

	docSvc := documentservice.NewWithDeferredVectorBuildMaintenance(manager, maintenance)
	defer func() {
		if closeErr := docSvc.Close(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close document service: %w", closeErr))
		}
	}()

	httpLn, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		return fmt.Errorf("listen http %s: %w", *httpAddr, err)
	}
	defer func() { _ = httpLn.Close() }()

	nativeLn, err := net.Listen("tcp", *nativeAddr)
	if err != nil {
		return fmt.Errorf("listen native %s: %w", *nativeAddr, err)
	}
	defer func() { _ = nativeLn.Close() }()

	var httpWG sync.WaitGroup
	baseHandler := documentservice.NewHandler(docSvc)
	httpSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpWG.Add(1)
			defer httpWG.Done()
			baseHandler.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	nativeSrv := nativewire.NewServer(nativewire.ServerOptions{
		Collections:     manager,
		Backend:         backend,
		DocumentService: docSvc,
		MaxFrameSize:    *maxFrameSize,
	})
	defer func() {
		if closeErr := nativeSrv.Close(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close native server: %w", closeErr))
		}
	}()

	ctx, stopSignals := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if *exitOnStdinEOF {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			cancel()
		}()
	}

	errCh := make(chan error, 2)
	go func() {
		if serveErr := httpSrv.Serve(httpLn); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http serve: %w", serveErr)
			cancel()
			return
		}
		errCh <- nil
	}()
	go func() {
		if serveErr := nativeSrv.Serve(ctx, nativeLn); serveErr != nil &&
			!errors.Is(serveErr, context.Canceled) &&
			!errors.Is(serveErr, context.DeadlineExceeded) &&
			!errors.Is(serveErr, net.ErrClosed) &&
			!errors.Is(serveErr, nativewire.ErrServerClosed) {
			errCh <- fmt.Errorf("native serve: %w", serveErr)
			cancel()
			return
		}
		errCh <- nil
	}()

	announcement := readyAnnouncement{
		HTTPURL:       "http://" + httpLn.Addr().String(),
		NativeAddress: nativeLn.Addr().String(),
	}
	raw, err := json.Marshal(announcement)
	if err != nil {
		cancel()
		return fmt.Errorf("marshal ready line: %w", err)
	}
	bw := bufio.NewWriter(os.Stdout)
	if _, err := bw.Write(append(raw, '\n')); err != nil {
		cancel()
		return fmt.Errorf("write ready line: %w", err)
	}
	if err := bw.Flush(); err != nil {
		cancel()
		return fmt.Errorf("flush ready line: %w", err)
	}

	<-ctx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		retErr = errors.Join(retErr, fmt.Errorf("http shutdown: %w", err))
		if closeErr := httpSrv.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
			retErr = errors.Join(retErr, fmt.Errorf("http force close: %w", closeErr))
		}
	}
	if err := nativeSrv.Close(); err != nil {
		retErr = errors.Join(retErr, fmt.Errorf("native shutdown: %w", err))
	}
	for i := 0; i < 2; i++ {
		if serveErr := <-errCh; serveErr != nil {
			retErr = errors.Join(retErr, serveErr)
		}
	}
	httpWG.Wait()
	return retErr
}
