package broker

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// WSHandler 主 WebSocket 服务处理
type WSHandler struct {
	store  *Store
	engine *OrderEngine
	wsHub  *WSHub
	logger *slog.Logger
}

func NewWSHandler(store *Store, engine *OrderEngine, wsHub *WSHub, logger *slog.Logger) *WSHandler {
	return &WSHandler{store: store, engine: engine, wsHub: wsHub, logger: logger}
}

func (h *WSHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
	})
	if err != nil {
		h.logger.Error("accept", "err", err)
		return
	}
	defer conn.Close(websocket.StatusInternalError, "exit")

	userAlias := r.URL.Query().Get("user_alias")
	if userAlias == "" {
		userAlias = "anonymous"
	}
	h.wsHub.Add(userAlias, conn)
	defer h.wsHub.Remove(userAlias, conn)

	ctx := r.Context()
	for {
		_, raw, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var base WSMessage
		if err := json.Unmarshal(raw, &base); err != nil {
			continue
		}
		base.UserAlias = userAlias

		switch base.Type {
		case "place_order":
			var req PlaceOrderRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				continue
			}
			req.UserAlias = userAlias
			order, err := h.engine.PlaceOrder(ctx, req)
			if err != nil {
				if err := wsjson.Write(ctx, conn, map[string]any{"type": "error", "reason": err.Error()}); err != nil {
					return
				}
				continue
			}
			if err := wsjson.Write(ctx, conn, map[string]any{"type": "order_ack", "order_id": order.ID, "status": order.Status}); err != nil {
				return
			}

		case "cancel_order":
			var cancelReq struct {
				OrderID int64 `json:"order_id"`
			}
			if err := json.Unmarshal(raw, &cancelReq); err != nil {
				continue
			}
			if err := h.engine.CancelOrder(ctx, cancelReq.OrderID); err != nil {
				if err := wsjson.Write(ctx, conn, map[string]any{"type": "error", "reason": err.Error()}); err != nil {
					return
				}
				continue
			}
			if err := wsjson.Write(ctx, conn, map[string]any{"type": "cancel_ack", "order_id": cancelReq.OrderID}); err != nil {
				return
			}

		case "get_portfolio":
			acct, err := h.store.GetAccount(ctx, userAlias)
			if err != nil {
				if err := wsjson.Write(ctx, conn, map[string]any{"type": "error", "reason": err.Error()}); err != nil {
					return
				}
				continue
			}
			pos, err := h.store.GetAllPositions(ctx, userAlias)
			if err != nil {
				if err := wsjson.Write(ctx, conn, map[string]any{"type": "error", "reason": err.Error()}); err != nil {
					return
				}
				continue
			}
			if err := wsjson.Write(ctx, conn, PortfolioSnapshot{Account: acct, Positions: pos}); err != nil {
				return
			}

		case "subscribe_portfolio":
			if err := wsjson.Write(ctx, conn, map[string]any{"type": "subscribe_ack"}); err != nil {
				return
			}

		default:
			h.logger.Warn("unknown message type", "type", base.Type)
		}
	}
}
