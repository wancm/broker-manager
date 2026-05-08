package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/wancm/broker-manager/internal/broker"
)

func main() {
	envCandidates := []string{
		".env",
		"../.env",
		"../../.env",
		"../../../.env",
	}
	envLoaded := false
	for _, p := range envCandidates {
		if err := godotenv.Load(p); err == nil {
			envLoaded = true
			break
		}
	}

	loggerWSURL := os.Getenv("LOGGER_WS_URL")
	if loggerWSURL == "" {
		loggerWSURL = "ws://127.0.0.1:9500"
	}
	logger, logFwd := broker.NewLoggerWithWS(os.Getenv("LOG_FORMAT"), loggerWSURL, "broker-manager")

	if envLoaded {
		logger.Info("loaded env file")
	} else {
		logger.Info(".env not found in any candidate path, using system environment variables")
	}

	cfg := broker.LoadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go logFwd.Run(ctx)

	pool, err := pgxpool.New(ctx, cfg.DBConn)
	if err != nil {
		logger.Error("database connect", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	// 执行数据库迁移
	if _, err := pool.Exec(ctx, broker.MigrationSQL); err != nil {
		logger.Error("migration failed", "err", err)
		os.Exit(1)
	}

	store := broker.NewStore(pool)
	wsHub := broker.NewWSHub(logger)
	engine := broker.NewOrderEngine(store, wsHub, logger)

	mainMux := http.NewServeMux()
	mainMux.Handle("/ws", broker.NewWSHandler(store, engine, wsHub, logger))

	tickMux := http.NewServeMux()
	tickMux.Handle("/ticks", broker.NewTickListener(engine, logger))

	// 启动两个监听端口
	srv := &http.Server{Addr: cfg.ServicePort, Handler: mainMux}
	tickSrv := &http.Server{Addr: cfg.TickPort, Handler: tickMux}

	go func() {
		logger.Info("broker-manager main service listening on " + cfg.ServicePort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("main server failed", "err", err)
		}
	}()
	go func() {
		logger.Info("broker-manager tick service listening on " + cfg.TickPort)
		if err := tickSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("tick server failed", "err", err)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("main server shutdown failed", "err", err)
	}
	if err := tickSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("tick server shutdown failed", "err", err)
	}
}
