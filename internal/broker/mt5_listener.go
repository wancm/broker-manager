package broker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"
)

// MT5Listener accepts the raw newline-delimited JSON tick stream from Mt5Bridge.dll.
type MT5Listener struct {
	engine *OrderEngine
	logger *slog.Logger
}

func NewMT5Listener(engine *OrderEngine, logger *slog.Logger) *MT5Listener {
	return &MT5Listener{engine: engine, logger: logger}
}

func (l *MT5Listener) ListenAndServe(ctx context.Context, addr string) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	return l.serve(ctx, ln)
}

func (l *MT5Listener) serve(ctx context.Context, ln net.Listener) error {
	l.logger.Info("mt5 tick listener bound", "addr", ln.Addr().String())
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go l.handleConn(ctx, conn)
	}
}

func (l *MT5Listener) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	log := l.logger.With("remote", conn.RemoteAddr().String())
	log.Info("mt5 bridge connected")

	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetKeepAlive(true)
		_ = tcp.SetKeepAlivePeriod(30 * time.Second)
	}

	dec := json.NewDecoder(conn)
	var ticks uint64
	for {
		var t Tick
		if err := dec.Decode(&t); err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				log.Info("mt5 bridge disconnected", "ticks_received", ticks)
				return
			}
			log.Warn("decode error, closing connection", "err", err)
			return
		}
		ticks++
		l.engine.UpdatePrice(t.Symbol, t)
		if err := l.engine.ProcessPendingOrders(ctx, t.Symbol); err != nil {
			log.Error("process pending orders", "err", err)
		}
	}
}
