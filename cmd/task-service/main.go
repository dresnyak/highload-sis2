package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/fault"
	"highload-sis2/internal/metrics"
	"highload-sis2/internal/repository/cache"
	taskrepo "highload-sis2/internal/repository/task"
	userrepo "highload-sis2/internal/repository/user"
	"highload-sis2/internal/resilience"
	"highload-sis2/internal/service/auth"
	"highload-sis2/internal/service/task"
	"highload-sis2/internal/service/user"
	"highload-sis2/internal/transport/grpcserver"
	"highload-sis2/internal/transport/httpserver"
	"highload-sis2/migrations"
)

type config struct {
	httpAddr, grpcAddr, adminAddr string
	primaryDSN, replicaDSN        string
	redisAddr                     string
	cacheEnabled                  bool
	runMigrations                 bool
	rateLimitEnabled              bool
	primaryConns, replicaConns    int32
	bulkheadReads, bulkheadWrites int
	redisPoolSize                 int
	shutdownTimeout               time.Duration
	secret                        []byte
	faults                        fault.Config
}

func loadConfig() (config, error) {
	c := config{
		httpAddr:   envOr("HTTP_ADDR", ":8080"),
		grpcAddr:   envOr("GRPC_ADDR", ":9090"),
		adminAddr:  envOr("ADMIN_ADDR", ":8081"),
		primaryDSN: os.Getenv("PRIMARY_DSN"),
		replicaDSN: os.Getenv("REPLICA_DSN"),
		redisAddr:  envOr("REDIS_ADDR", "localhost:6379"),
		secret:     []byte(os.Getenv("JWT_SECRET")),
	}
	if len(c.secret) == 0 {
		return c, errors.New("JWT_SECRET is not set")
	}
	if c.primaryDSN == "" {
		return c, errors.New("PRIMARY_DSN is not set")
	}
	if c.replicaDSN == "" {
		c.replicaDSN = c.primaryDSN
	}
	var err error
	if c.cacheEnabled, err = envBool("CACHE_ENABLED", true); err != nil {
		return c, err
	}
	if c.runMigrations, err = envBool("RUN_MIGRATIONS", true); err != nil {
		return c, err
	}
	if c.rateLimitEnabled, err = envBool("RATE_LIMIT_ENABLED", true); err != nil {
		return c, err
	}
	defaultConns, err := envInt("DB_MAX_CONNS", 20)
	if err != nil {
		return c, err
	}
	primaryConns, err := envInt("DB_PRIMARY_CONNS", defaultConns)
	if err != nil {
		return c, err
	}
	replicaConns, err := envInt("DB_REPLICA_CONNS", defaultConns)
	if err != nil {
		return c, err
	}
	c.primaryConns, c.replicaConns = int32(primaryConns), int32(replicaConns)
	if c.redisPoolSize, err = envInt("REDIS_POOL_SIZE", cache.DefaultPoolSize); err != nil {
		return c, err
	}
	if c.bulkheadReads, err = envInt("BULKHEAD_READS", 0); err != nil {
		return c, err
	}
	if c.bulkheadWrites, err = envInt("BULKHEAD_WRITES", 0); err != nil {
		return c, err
	}
	shutdown, err := time.ParseDuration(envOr("SHUTDOWN_TIMEOUT", "20s"))
	if err != nil {
		return c, fmt.Errorf("SHUTDOWN_TIMEOUT: %w", err)
	}
	c.shutdownTimeout = shutdown
	if c.faults, err = fault.FromEnv(); err != nil {
		return c, err
	}
	return c, nil
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("task-service stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.runMigrations {
		if err := migrations.Up(ctx, cfg.primaryDSN); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}

	primary, err := taskrepo.NewPool(ctx, cfg.primaryDSN, cfg.primaryConns)
	if err != nil {
		return fmt.Errorf("primary pool: %w", err)
	}
	defer primary.Close()
	replica, err := taskrepo.NewPool(ctx, cfg.replicaDSN, cfg.replicaConns)
	if err != nil {
		return fmt.Errorf("replica pool: %w", err)
	}
	defer replica.Close()
	metrics.RegisterPool("primary", primary)
	metrics.RegisterPool("replica", replica)

	rdb := cache.NewRedisPool(cfg.redisAddr, cfg.redisPoolSize)
	defer rdb.Close()

	repo := taskrepo.NewRepo(primary, replica)
	taskCache := cache.New(rdb, repo, cfg.cacheEnabled, log)
	breaker := resilience.NewRedisBreaker(resilience.DefaultRedisBreaker(), log, func() {
		taskCache.RepairAfterOutage(context.Background())
	})
	taskCache.WithBreaker(breaker)
	registerCacheMetrics(taskCache)

	svc := task.NewService(repo, taskCache, taskCache)
	users, err := user.NewService(userrepo.NewRepo(primary), user.BcryptHasher{Cost: bcrypt.DefaultCost}, cfg.secret, user.DefaultTokenTTL)
	if err != nil {
		return fmt.Errorf("user service: %w", err)
	}

	var limiter *resilience.RateLimiter
	if cfg.rateLimitEnabled {
		limiter = resilience.NewRateLimiter(resilience.DefaultRate(), rdb, breaker)
	}
	bulkhead := resilience.NewBulkhead(cfg.bulkheadReads, cfg.bulkheadWrites)

	interceptors := []grpc.UnaryServerInterceptor{metrics.UnaryServerInterceptor()}
	if cfg.faults.Enabled() {
		log.Warn("fault injection is ON", "unavailable_rate", cfg.faults.UnavailableRate,
			"after_commit_rate", cfg.faults.AfterCommitRate, "delay", cfg.faults.Delay)
		interceptors = append(interceptors, cfg.faults.UnaryServerInterceptor())
	}
	interceptors = append(interceptors,
		resilience.BulkheadInterceptor(bulkhead),
		auth.UnaryServerInterceptor(cfg.secret, grpcserver.PublicUserMethods...))
	if limiter != nil {
		interceptors = append(interceptors, resilience.RateLimitInterceptor(limiter, auth.UserID))
	}
	grpcSrv := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...))
	taskv1.RegisterTaskServiceServer(grpcSrv, grpcserver.NewTaskServer(svc))
	taskv1.RegisterUserServiceServer(grpcSrv, grpcserver.NewUserServer(users, int64(user.DefaultTokenTTL.Seconds())))
	reflection.Register(grpcSrv)

	// MOCK: no API Gateway, clients reach task-service through the ingress; in production a gateway does TLS, auth and routing.
	httpSrv := httpserver.NewServer(cfg.httpAddr, httpserver.New(svc, users, cfg.secret,
		httpserver.Options{Faults: cfg.faults, Limiter: limiter, Bulkhead: bulkhead}, log))

	admin := metrics.NewAdmin(cfg.adminAddr, primary.Ping)
	admin.Start(log)

	lis, err := net.Listen("tcp", cfg.grpcAddr)
	if err != nil {
		return err
	}
	errCh := make(chan error, 2)
	go func() { errCh <- grpcSrv.Serve(lis) }()
	go func() {
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	log.Info("task-service listening", "http", cfg.httpAddr, "grpc", cfg.grpcAddr, "admin", cfg.adminAddr,
		"cache_enabled", cfg.cacheEnabled, "bulkhead_reads", cfg.bulkheadReads, "bulkhead_writes", cfg.bulkheadWrites)

	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}

	admin.SetNotReady()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()
	stopped := make(chan struct{})
	go func() { grpcSrv.GracefulStop(); close(stopped) }()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Warn("http shutdown", "err", err)
	}
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		grpcSrv.Stop()
	}
	_ = admin.Shutdown(shutdownCtx)
	st := taskCache.Stats()
	log.Info("task-service stopped", "cache_hits", st.Hits, "cache_misses", st.Misses,
		"cache_invalidation_failures", st.InvalidationFailures)
	return nil
}

func registerCacheMetrics(c *cache.TaskCache) {
	promauto.NewCounterFunc(prometheus.CounterOpts{Name: "cache_hits_total", Help: "Cache hits."},
		func() float64 { return float64(c.Stats().Hits) })
	promauto.NewCounterFunc(prometheus.CounterOpts{Name: "cache_misses_total", Help: "Cache misses."},
		func() float64 { return float64(c.Stats().Misses) })
	promauto.NewCounterFunc(prometheus.CounterOpts{Name: "cache_redis_errors_total", Help: "Failed Redis calls, breaker rejections included."},
		func() float64 { return float64(c.Stats().RedisErrors) })
	promauto.NewCounterFunc(prometheus.CounterOpts{Name: "cache_invalidation_failures_total", Help: "Writes whose cache version could not be bumped."},
		func() float64 { return float64(c.Stats().InvalidationFailures) })
	promauto.NewGaugeFunc(prometheus.GaugeOpts{Name: "cache_dirty_users", Help: "Users written while Redis was unavailable."},
		func() float64 { return float64(c.DirtyUsers()) })
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func envBool(key string, def bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}
