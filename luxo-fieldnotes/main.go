package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	notes_luxo "fieldnotes2/service/notes/luxo"
	notes_resolver "fieldnotes2/service/notes/resolver"

	"github.com/light-speak/luxo/pkg/lux"
	"github.com/light-speak/luxo/pkg/lux/dataloader"
	"github.com/light-speak/luxo/pkg/lux/luvia"
	pg "github.com/light-speak/luxo/pkg/lux/pg"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"
)

//go:embed web/index.html
var indexHTML []byte

var Version = "v2-embedded"

var schemaStatements = []string{
	`CREATE TABLE "accounts" (
		"id" TEXT NOT NULL PRIMARY KEY,
		"email" TEXT NOT NULL,
		"password" TEXT NOT NULL
	)`,
	`CREATE UNIQUE INDEX "accounts_email_key" ON "accounts" ("email")`,
	`CREATE TABLE "notes" (
		"id" SERIAL PRIMARY KEY,
		"body" TEXT NOT NULL DEFAULT '',
		"done" BOOLEAN NOT NULL DEFAULT FALSE,
		"notebook_id" BIGINT NOT NULL,
		"owner_id" TEXT NOT NULL,
		"pinned" BOOLEAN NOT NULL DEFAULT FALSE,
		"title" TEXT NOT NULL
	)`,
	`CREATE INDEX "idx_notes_owner_id" ON "notes" ("owner_id")`,
	`CREATE INDEX "idx_notes_notebook_id" ON "notes" ("notebook_id")`,
	`CREATE INDEX "idx_notes_title" ON "notes" ("title")`,
	`CREATE INDEX "idx_notes_done" ON "notes" ("done")`,
	`CREATE INDEX "idx_notes_pinned" ON "notes" ("pinned")`,
	`CREATE TABLE "notebooks" (
		"id" SERIAL PRIMARY KEY,
		"color" TEXT NOT NULL DEFAULT '#256448',
		"name" TEXT NOT NULL,
		"owner_id" TEXT NOT NULL
	)`,
	`CREATE INDEX "idx_notebooks_owner_id" ON "notebooks" ("owner_id")`,
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listenAddr := envOr("LISTEN_ADDR", "127.0.0.1:8090")
	dataDir := envOr("DATA_DIR", filepath.Join("data", "treedb"))
	if os.Getenv("JWT_SECRET") == "" {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			log.Fatalf("generate JWT_SECRET: %v", err)
		}
		_ = os.Setenv("JWT_SECRET", hex.EncodeToString(buf))
	}

	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatalf("mkdir data dir: %v", err)
	}

	// 1. Open embedded TreeDB (WAL durable)
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dataDir)
	store, err := treedb.Open(opts)
	if err != nil {
		log.Fatalf("open treedb: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("close treedb: %v", err)
		}
	}()

	backend, err := store.NativeSemanticBackend()
	if err != nil {
		log.Fatalf("native semantic backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() {
		if err := mgr.Close(); err != nil {
			log.Printf("close collections manager: %v", err)
		}
	}()

	// 2. Apply Luxo-generated DDL idempotently (verifying 42P07 + DEFAULT clauses!)
	sqlDB := tdbsql.OpenDB(mgr)
	if err := initSchema(ctx, sqlDB); err != nil {
		_ = sqlDB.Close()
		log.Fatalf("init schema: %v", err)
	}
	_ = sqlDB.Close()

	// 3. Start in-process pgwire listener on a private Unix domain socket
	sockDir, err := os.MkdirTemp("", "fieldnotes-pg-*")
	if err != nil {
		log.Fatalf("mkdir pgwire socket dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(sockDir) }()
	if err := os.Chmod(sockDir, 0o700); err != nil {
		log.Fatalf("chmod pgwire socket dir: %v", err)
	}
	sockPath := filepath.Join(sockDir, ".s.PGSQL.5432")
	pgSrv := pgwire.New(mgr, pgwire.Config{
		DefaultEngine: "row",
	})
	pgLn, err := pgSrv.Listen("unix", sockPath)
	if err != nil {
		log.Fatalf("pgwire listen: %v", err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		log.Fatalf("chmod pgwire socket: %v", err)
	}
	go func() {
		if err := pgSrv.Serve(pgLn); err != nil && !errors.Is(err, net.ErrClosed) {
			log.Printf("pgwire serve: %v", err)
		}
	}()
	defer func() { _ = pgSrv.Close() }()

	dsn := fmt.Sprintf("postgres://treedb:treedb@/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	log.Printf("embedded pgwire listening on unix:%s (data=%s)", sockPath, dataDir)

	// 4. Start internal Luxo / Luvia server on another ephemeral loopback port
	luviaLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("reserve luvia port: %v", err)
	}
	_, luviaPort, _ := net.SplitHostPort(luviaLn.Addr().String())
	_ = luviaLn.Close()
	_ = os.Setenv("APP_PORT", luviaPort)
	_ = os.Setenv("PORT", luviaPort)
	_ = os.Setenv("HOST", "127.0.0.1")

	gw := luvia.New()
	if err := notes_luxo.RegisterSchema(gw.Router.Schema); err != nil {
		log.Fatalf("register schema: %v", err)
	}

	cfg := lux.DBConfigFromEnv()
	db, err := pg.NewDBWithConfig(ctx, dsn, cfg)
	if err != nil {
		log.Fatalf("luxo pg connect: %v", err)
	}
	defer db.Close()

	gw.SetRuntimeDependencyStatsProvider(db)
	notesApp := notes_luxo.NewFromDB(db)
	notes_resolver.Setup(notesApp)
	notesApp.SetLoaders(notes_luxo.NewDefaultLoaders(notesApp, dataloader.DefaultConfig()))

	gw.AddModule("notes")
	if err := notes_luxo.RegisterHandlers(gw.Router, notesApp); err != nil {
		log.Fatalf("register handlers: %v", err)
	}
	if err := notes_luxo.RegisterFederationResolvers(gw.Router, notesApp); err != nil {
		log.Fatalf("register federation resolvers: %v", err)
	}

	gwErrCh := make(chan error, 1)
	go func() {
		if err := gw.ServeWithReadiness(Version, db.CheckReady); err != nil && !errors.Is(err, http.ErrServerClosed) {
			gwErrCh <- err
			return
		}
		gwErrCh <- nil
	}()

	// Wait for internal Luvia listener and fail fast if startup fails or times out
	luviaURL := "http://127.0.0.1:" + luviaPort
	if err := waitReady(ctx, luviaURL+"/health", gwErrCh); err != nil {
		log.Fatalf("internal luvia gateway failed to become ready: %v", err)
	}

	// 5. Public single-port HTTP server serving embedded UI + /luvia proxy
	target, _ := url.Parse(luviaURL)
	proxy := httputil.NewSingleHostReverseProxy(target)

	mux := http.NewServeMux()
	mux.Handle("/luvia", proxy)
	mux.Handle("/luvia/", proxy)
	mux.Handle("/health", proxy)
	mux.Handle("/ready", proxy)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexHTML)
	})

	publicLn, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("http listen %s: %v", listenAddr, err)
	}
	httpSrv := &http.Server{
		Handler: mux,
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutCtx); err != nil {
			log.Printf("http shutdown error: %v", err)
		}
	}()

	log.Printf("Fieldnotes v2 (single binary, embedded TreeDB + pgwire + Luxo) ready at http://%s", publicLn.Addr().String())
	if err := httpSrv.Serve(publicLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
		stop()
		<-shutdownDone
		log.Fatalf("http server: %v", err)
	}
	// Wait for Shutdown() to finish draining in-flight requests before deferred DB/pgwire closes run.
	<-shutdownDone
}

func initSchema(ctx context.Context, db *sql.DB) error {
	for _, stmt := range schemaStatements {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			var sqlErr interface{ SQLState() string }
			if errors.As(err, &sqlErr) && (sqlErr.SQLState() == "42P07" || sqlErr.SQLState() == "42710") {
				continue
			}
			if strings.Contains(err.Error(), "already exists") {
				continue
			}
			return fmt.Errorf("exec %q: %w", stmt, err)
		}
	}
	return nil
}

func waitReady(ctx context.Context, rawURL string, errCh <-chan error) error {
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-errCh:
			if err != nil {
				return err
			}
			return errors.New("gateway exited before becoming ready")
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("%s did not report 200 within 10s", rawURL)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
