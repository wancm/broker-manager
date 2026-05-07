package broker

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// wsOrderer is the subset of OrderEngine methods consumed by WSHandler.
type wsOrderer interface {
	PlaceOrder(ctx context.Context, req PlaceOrderRequest) (*Order, error)
	CancelOrder(ctx context.Context, orderID int64) error
}

// wsStorer is the subset of Store methods consumed by WSHandler.
type wsStorer interface {
	GetAccount(ctx context.Context, userAlias string) (AccountSnapshot, error)
	GetAllPositions(ctx context.Context, userAlias string) ([]Position, error)
}

// WSHandler 主 WebSocket 服务处理
type WSHandler struct {
	store  wsStorer
	engine wsOrderer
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
		h.logger.Error("websocket accept", "err", err)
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
			h.logger.Info("ws connection closed", "user", userAlias, "err", err)
			return
		}
		var base WSMessage
		if err := json.Unmarshal(raw, &base); err != nil {
			h.logger.Warn("unmarshal envelope", "err", err)
			if err := h.writeError(ctx, conn, "invalid JSON: "+err.Error()); err != nil {
				return
			}
			continue
		}
		base.UserAlias = userAlias

		switch base.Type {
		case MsgPlaceOrder:
			var req PlaceOrderRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				h.logger.Warn("unmarshal place_order", "err", err)
				if err := h.writeError(ctx, conn, err.Error()); err != nil {
					return
				}
				continue
			}
			req.UserAlias = userAlias
			order, err := h.engine.PlaceOrder(ctx, req)
			if err != nil {
				h.logger.Error("place order", "user", userAlias, "err", err)
				if err := h.writeError(ctx, conn, err.Error()); err != nil {
					return
				}
				continue
			}
			if err := wsjson.Write(ctx, conn, map[string]any{
				"type":     MsgOrderAck,
				"order_id": order.ID,
				"status":   order.Status,
			}); err != nil {
				return
			}

		case MsgCancelOrder:
			var req struct {
				OrderID int64 `json:"order_id"`
			}
			if err := json.Unmarshal(raw, &req); err != nil {
				h.logger.Warn("unmarshal cancel_order", "err", err)
				if err := h.writeError(ctx, conn, err.Error()); err != nil {
					return
				}
				continue
			}
			if err := h.engine.CancelOrder(ctx, req.OrderID); err != nil {
				h.logger.Error("cancel order", "orderID", req.OrderID, "err", err)
				if err := h.writeError(ctx, conn, err.Error()); err != nil {
					return
				}
				continue
			}
			if err := wsjson.Write(ctx, conn, map[string]any{
				"type":     MsgCancelAck,
				"order_id": req.OrderID,
			}); err != nil {
				return
			}

		case MsgGetPortfolio:
			acct, err := h.store.GetAccount(ctx, userAlias)
			if err != nil {
				h.logger.Error("get account", "user", userAlias, "err", err)
				if err := h.writeError(ctx, conn, err.Error()); err != nil {
					return
				}
				continue
			}
			pos, err := h.store.GetAllPositions(ctx, userAlias)
			if err != nil {
				h.logger.Error("get all positions", "user", userAlias, "err", err)
				if err := h.writeError(ctx, conn, err.Error()); err != nil {
					return
				}
				continue
			}
			if err := wsjson.Write(ctx, conn, PortfolioSnapshot{Account: acct, Positions: pos}); err != nil {
				return
			}

		case MsgSubscribePortfolio:
			if err := wsjson.Write(ctx, conn, map[string]any{"type": MsgSubscribeAck}); err != nil {
				return
			}

		default:
			h.logger.Warn("unknown message type", "type", base.Type)
			if err := h.writeError(ctx, conn, "unknown message type: "+base.Type); err != nil {
				return
			}
		}
	}
}

func (h *WSHandler) writeError(ctx context.Context, conn *websocket.Conn, message string) error {
	resp := map[string]any{
		"type":   MsgError,
		"reason": message,
	}
	if err := wsjson.Write(ctx, conn, resp); err != nil {
		h.logger.Error("write error response", "err", err)
		return err
	}
	return nil
}
