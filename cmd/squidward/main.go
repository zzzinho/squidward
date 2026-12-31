// Command squidward 는 server, worker 하위 명령.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/zzzinho/squidward/internal/admin"
	"github.com/zzzinho/squidward/internal/anthropic"
	"github.com/zzzinho/squidward/internal/server"
	"github.com/zzzinho/squidward/internal/store"
	"github.com/zzzinho/squidward/internal/workerctl"
)

const (
	workerTokenEnv = "SQUIDWARD_WORKER_TOKEN"
	adminTokenEnv  = "SQUIDWARD_ADMIN_TOKEN"
	// apiKeyEnv 는 전용 이름. ANTHROPIC_API_KEY 는 다른 용도의 키로 과금될 수 있어 읽지 않음.
	apiKeyEnv = "SQUIDWARD_ANTHROPIC_API_KEY"
	// databaseURLEnv 는 비밀번호가 프로세스 인자에 드러나지 않도록 환경 변수로만 받음.
	databaseURLEnv = "SQUIDWARD_DATABASE_URL"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if !workerctl.Reported(err) {
			fmt.Fprintln(os.Stderr, "squidward:", err)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if len(args) > 0 {
		switch args[0] {
		case "server":
			return runServer(ctx, args[1:], log)
		case "worker":
			cli, err := workerctl.New()
			if err != nil {
				return err
			}
			return cli.Command(ctx, args[1:])
		}
	}
	return errors.New("usage: squidward server [flags] | squidward worker <command>")
}

func runServer(ctx context.Context, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:8080", "job API listen address, empty to run the admin UI only")
	adminAddr := fs.String("admin-addr", "127.0.0.1:8081", "admin UI listen address, empty to disable")
	db := fs.String("db", "squidward.db", "SQLite database file, ignored when "+databaseURLEnv+" is set")
	var opts store.Options
	fs.DurationVar(&opts.Lease, "lease", 2*time.Minute, "lease duration")
	fs.DurationVar(&opts.TTL, "ttl", 24*time.Hour, "expiry of queued jobs")
	fs.IntVar(&opts.MaxAttempts, "max-attempts", 3, "attempts before a job fails")
	apiURL := fs.String("api-url", "", "Claude API base URL for testing, empty for api.anthropic.com")
	var cfg server.Config
	fs.IntVar(&cfg.Concurrency, "api-concurrency", 8, "concurrent Claude API jobs, each for stream and async")
	fs.DurationVar(&cfg.Recheck, "api-recheck", 10*time.Minute, "interval to retry the Claude API after credits run out")
	fs.Parse(args)
	if opts.Lease <= 0 || opts.TTL <= 0 || opts.MaxAttempts <= 0 {
		return errors.New("lease, ttl and max-attempts must be positive")
	}
	if *addr == "" && *adminAddr == "" {
		return errors.New("--addr and --admin-addr must not both be empty")
	}
	// 관리자 화면만 실행하는 프로세스는 작업 API 도 API 처리도 없음.
	jobAPI := *addr != ""
	cfg.WorkerToken = os.Getenv(workerTokenEnv)
	if key := strings.TrimSpace(os.Getenv(apiKeyEnv)); key != "" && jobAPI {
		cfg.API = anthropic.New(key, *apiURL)
	}
	if jobAPI && cfg.WorkerToken == "" && cfg.API == nil {
		return fmt.Errorf("%s or %s must be set", workerTokenEnv, apiKeyEnv)
	}
	adminCfg := admin.Config{Token: os.Getenv(adminTokenEnv), WorkerToken: cfg.WorkerToken}
	if *adminAddr != "" && adminCfg.Token == "" {
		return fmt.Errorf("%s must be set, or disable the admin UI with --admin-addr=\"\"", adminTokenEnv)
	}
	source, err := database(*db)
	if err != nil {
		return err
	}
	st, err := store.Open(source, opts)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := warnWithoutKey(ctx, st, log); err != nil {
		return err
	}
	var listeners []listener
	var jobs *server.Server
	if jobAPI {
		if jobs, err = server.New(st, cfg, log); err != nil {
			return err
		}
		if cfg.API != nil {
			log.Info("claude api enabled", "concurrency", cfg.Concurrency)
		}
		listeners = append(listeners, listener{"listening", *addr, jobs})
	}
	if *adminAddr != "" {
		ui, err := admin.New(st, adminCfg, log)
		if err != nil {
			return err
		}
		listeners = append(listeners, listener{"admin listening", *adminAddr, ui})
	}
	if jobs != nil {
		runCtx, stopRun := context.WithCancel(ctx)
		ran := make(chan struct{})
		go func() {
			defer close(ran)
			jobs.Run(runCtx)
		}()
		// st.Close 보다 먼저 실행되어, 하던 작업을 반납한 뒤 DB 를 닫음.
		defer func() {
			stopRun()
			<-ran
		}()
	}
	return serve(ctx, log, listeners)
}

// database 는 store.Open 의 source. 오류에는 값을 싣지 않음.
func database(file string) (string, error) {
	url := os.Getenv(databaseURLEnv)
	switch {
	case url == "" && strings.Contains(file, "://"):
		return "", fmt.Errorf("--db takes a file path: set %s for PostgreSQL", databaseURLEnv)
	case url == "":
		return file, nil
	case !strings.HasPrefix(url, "postgres://") && !strings.HasPrefix(url, "postgresql://"):
		return "", fmt.Errorf("%s must start with postgres:// or postgresql://", databaseURLEnv)
	}
	return url, nil
}

// warnWithoutKey 는 유효한 API 키가 없는 서버의 다음 할 일 안내.
func warnWithoutKey(ctx context.Context, st *store.Store, log *slog.Logger) error {
	keys, err := st.Keys(ctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(keys, func(k store.APIKey) bool { return k.RevokedAt.IsZero() }) {
		log.Warn("no active API key: issue one on the API keys page of the admin UI")
	}
	return nil
}

type listener struct {
	message string
	addr    string
	handler http.Handler
}

// serve 는 모든 listener 를 연 뒤 ctx 가 끝나거나 하나가 실패할 때까지 제공.
func serve(ctx context.Context, log *slog.Logger, listeners []listener) error {
	var servers []*http.Server
	var opened []net.Listener
	for _, l := range listeners {
		ln, err := net.Listen("tcp", l.addr)
		if err != nil {
			return err
		}
		defer ln.Close()
		opened = append(opened, ln)
		servers = append(servers, &http.Server{
			Handler:           l.handler,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       time.Minute,
			IdleTimeout:       2 * time.Minute,
			// 종료 신호에 long poll 도 함께 종료.
			BaseContext: func(net.Listener) context.Context { return ctx },
		})
	}
	errc := make(chan error, len(servers))
	for i, srv := range servers {
		log.Info(listeners[i].message, "addr", opened[i].Addr().String())
		go func() { errc <- srv.Serve(opened[i]) }()
	}
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var failed []error
	for _, srv := range servers {
		failed = append(failed, srv.Shutdown(shutdown))
	}
	return errors.Join(failed...)
}
