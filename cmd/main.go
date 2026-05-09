package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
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
		loggerWSURL = "ws://127.0.0.1:6000"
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

	store        := broker.NewStore(pool)
	wsHub        := broker.NewWSHub(logger)
	broadcastHub := broker.NewBroadcastHub(logger)
	engine       := broker.NewOrderEngine(store, wsHub, broadcastHub, logger)

	mt5Listener := broker.NewMT5Listener(engine, logger)
	go func() {
		for {
			if err := mt5Listener.ListenAndServe(ctx, cfg.MT5Addr); err != nil {
				logger.Error("mt5 listener failed, retrying in 5s", "err", err)
			}
			if ctx.Err() != nil {
				return
			}
			time.Sleep(5 * time.Second)
		}
	}()

	orderMux := http.NewServeMux()
	orderMux.Handle("/ws", broker.NewWSHandler(store, engine, wsHub, logger))

	broadcastMux := http.NewServeMux()
	broadcastMux.Handle("/ws", broker.NewBroadcastHandler(broadcastHub, logger))

	brokerAPIMux := http.NewServeMux()
	brokerAPIMux.Handle("/ws", broker.NewBrokerAPIHandler(store, logger))

	hbSrv        := startHeartbeat(":9002", logger)
	orderSrv     := &http.Server{Addr: cfg.OrderPort, Handler: orderMux}
	broadcastSrv := &http.Server{Addr: cfg.BroadcastPort, Handler: broadcastMux}
	brokerAPISrv := &http.Server{Addr: cfg.BrokerAPIPort, Handler: brokerAPIMux}

	serve := func(name, addr string, srv *http.Server) {
		logger.Info("broker-manager listening", "service", name, "addr", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server failed", "service", name, "err", err)
		}
	}
	go serve("order-management", cfg.OrderPort, orderSrv)
	go serve("broadcast", cfg.BroadcastPort, broadcastSrv)
	go serve("broker-api", cfg.BrokerAPIPort, brokerAPISrv)

	<-ctx.Done()
	logger.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = hbSrv.Shutdown(shutdownCtx)
	_ = orderSrv.Shutdown(shutdownCtx)
	_ = broadcastSrv.Shutdown(shutdownCtx)
	_ = brokerAPISrv.Shutdown(shutdownCtx)
}

func startHeartbeat(addr string, logger interface{ Info(string, ...any); Error(string, ...any) }) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"*"}})
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case t := <-ticker.C:
				if err := wsjson.Write(r.Context(), conn, map[string]int64{"ts": t.UnixMilli()}); err != nil {
					return
				}
			}
		}
	})
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		logger.Info("heartbeat listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("heartbeat server error", "err", err)
		}
	}()
	return srv
}
