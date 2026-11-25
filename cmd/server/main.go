package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"ncd-orderbook/internal/api"
	"ncd-orderbook/internal/auth"
	"ncd-orderbook/internal/resp"
	"ncd-orderbook/internal/store"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// healthcheck lets the container check itself without curl in the image:
// `server -healthcheck` exits 0 when /healthz answers 200.
func healthcheck() {
	c := &http.Client{Timeout: 2 * time.Second}
	res, err := c.Get("http://127.0.0.1:" + env("PORT", "8080") + "/healthz")
	if err != nil || res.StatusCode != http.StatusOK {
		os.Exit(1)
	}
	os.Exit(0)
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		healthcheck()
	}
	level := slog.LevelInfo
	if env("LOG_LEVEL", "info") == "debug" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr { // timestamps in UTC wherever this runs
			if a.Key == slog.TimeKey {
				a.Value = slog.TimeValue(a.Value.Time().UTC())
			}
			return a
		}}))

	adminKey, jwtSecret := os.Getenv("ADMIN_KEY"), os.Getenv("JWT_SECRET")
	if adminKey == "" || len(jwtSecret) < 16 {
		// Refuse to start with missing secrets rather than invent them: a secret
		// made up at boot would differ per instance and die with every restart.
		log.Error("ADMIN_KEY and JWT_SECRET (16+ characters) must be set")
		os.Exit(1)
	}
	opts, err := resp.ParseURL(env("REDIS_URL", "redis://localhost:6379"))
	if err != nil {
		log.Error("bad REDIS_URL", "err", err.Error()) // never log the URL itself: it can hold a password
		os.Exit(1)
	}
	opts.PoolSize, _ = strconv.Atoi(env("REDIS_POOL_SIZE", "128"))
	opts.IOTimeout = 30 * time.Second // scripts wait out a slow fsync rather than fail
	pool := resp.NewPool(opts)
	opts.PoolSize, _ = strconv.Atoi(env("REDIS_AUX_POOL_SIZE", "32"))
	opts.IOTimeout = 5 * time.Second
	aux := resp.NewPool(opts)
	// PAN_HASH_KEY keys the PAN hash. It defaults to a key derived from
	// JWT_SECRET; either way it must stay the same for as long as issues are open.
	st := store.New(pool, aux, []byte(env("PAN_HASH_KEY", "pan:"+jwtSecret)))

	hostname, _ := os.Hostname()
	srv := &api.Server{
		Store: st, Pool: pool, AdminKey: adminKey, Log: log, Instance: env("INSTANCE_ID", hostname),
		Signer: auth.NewSigner(jwtSecret, 24*time.Hour),
	}
	httpSrv := &http.Server{
		Addr:              ":" + env("PORT", "8080"),
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	// The server starts even if Redis is not up yet: /healthz says alive,
	// /readyz says not ready, and requests fail closed with 503 until it is.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if err := st.Ready(ctx); err != nil {
		log.Warn("datastore not reachable at startup; serving 503 until it is", "err", err.Error())
	}
	cancel()

	go func() {
		log.Info("listening", "addr", httpSrv.Addr, "instance", srv.Instance)
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err.Error())
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Info("shutting down")
	sctx, scancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer scancel()
	httpSrv.Shutdown(sctx)
	pool.Close()
	aux.Close()
}
