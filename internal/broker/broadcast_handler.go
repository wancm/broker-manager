package broker

import (
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
)

// BroadcastHandler accepts subscribe-only WebSocket connections on :8000.
// Clients receive all order matching updates pushed by BroadcastHub.
type BroadcastHandler struct {
	hub    *BroadcastHub
	logger *slog.Logger
}

func NewBroadcastHandler(hub *BroadcastHub, logger *slog.Logger) *BroadcastHandler {
	return &BroadcastHandler{hub: hub, logger: logger}
}

func (h *BroadcastHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
	})
	if err != nil {
		h.logger.Error("broadcast accept", "err", err)
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "closing")

	h.hub.Add(conn)
	defer h.hub.Remove(conn)

	// Block until client disconnects; this endpoint is send-only.
	ctx := r.Context()
	for {
		if _, _, err := conn.Read(ctx); err != nil {
			return
		}
	}
}
