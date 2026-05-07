package broker

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// tickEnginer is the subset of OrderEngine methods consumed by TickListener.
type tickEnginer interface {
	UpdatePrice(symbol string, tick Tick)
	ProcessPendingOrders(ctx context.Context, symbol string) error
}

// TickListener 监听行情推送
type TickListener struct {
	engine tickEnginer
	logger *slog.Logger
}

func NewTickListener(engine *OrderEngine, logger *slog.Logger) *TickListener {
	return &TickListener{engine: engine, logger: logger}
}

func (tl *TickListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
	})
	if err != nil {
		tl.logger.Error("tick listener accept", "err", err)
		return
	}
	defer conn.Close(websocket.StatusInternalError, "closing")

	ctx := r.Context()
	for {
		var tick Tick
		if err := wsjson.Read(ctx, conn, &tick); err != nil {
			tl.logger.Info("tick connection closed", "err", err)
			return
		}
		tl.engine.UpdatePrice(tick.Symbol, tick)
		if err := tl.engine.ProcessPendingOrders(ctx, tick.Symbol); err != nil {
			tl.logger.Error("process pending orders", "err", err)
		}
	}
}
