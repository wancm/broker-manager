package broker

import (
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// TickListener 监听行情推送
type TickListener struct {
	store  *Store
	engine *OrderEngine
	logger *slog.Logger
}

func NewTickListener(store *Store, engine *OrderEngine, logger *slog.Logger) *TickListener {
	return &TickListener{store: store, engine: engine, logger: logger}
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
		tl.engine.priceCache.Store(tick.Symbol, tick)
		if err := tl.engine.ProcessPendingOrders(ctx, tick.Symbol); err != nil {
			tl.logger.Error("process pending orders", "err", err)
		}
	}
}
