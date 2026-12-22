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
	"github.com/light-speak/luxo/pkg/lux/api"
	"github.com/light-speak/luxo/pkg/lux/auth"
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
	if err := run(); err != nil {
		log.Fatalf("%v", err)
	}
}

func run() error {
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

	// 4. Mount Luxo / Luvia router directly on the single public HTTP server
	// (no secondary loopback port, close-and-rebind race, or reverse proxy).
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

	jwtCfg, err := auth.LoadConfig()
	if err != nil {
		return fmt.Errorf("load auth config: %w", err)
	}
	if jwtCfg.Expires < time.Second {
		return fmt.Errorf("JWT_EXPIRES must be at least 1s, got %s", jwtCfg.Expires)
	}
	gw.Router.Version = Version
	var luviaHandler http.Handler = gw.Router
	luviaHandler = api.TraceMiddleware(luviaHandler)
	luviaHandler = luvia.AuthMiddleware(jwtCfg, luviaHandler)

	// 5. Public single-port HTTP server serving embedded UI + /luvia directly
	mux := http.NewServeMux()
	mux.Handle("/luvia", luviaHandler)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if err := db.CheckReady(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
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
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	shutdownErrCh := make(chan error, 1)
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := httpSrv.Shutdown(shutCtx)
		if err != nil {
			_ = httpSrv.Close()
		}
		shutdownErrCh <- err
	}()

	log.Printf("Fieldnotes v2 (single binary, embedded TreeDB + pgwire + Luxo) ready at http://%s", publicLn.Addr().String())
	serveErr := httpSrv.Serve(publicLn)
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		stop()
		<-shutdownErrCh
		return fmt.Errorf("http server: %w", serveErr)
	}
	// Wait for Shutdown() to finish draining in-flight requests before deferred DB/pgwire closes run.
	if shutErr := <-shutdownErrCh; shutErr != nil {
		return fmt.Errorf("http shutdown: %w", shutErr)
	}
	return nil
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

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
