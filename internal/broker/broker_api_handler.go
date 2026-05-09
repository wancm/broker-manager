package broker

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// brokerAPIStorer is the subset of Store needed by BrokerAPIHandler.
type brokerAPIStorer interface {
	GetAccount(ctx context.Context, userAlias string) (AccountSnapshot, error)
	GetAllPositions(ctx context.Context, userAlias string) ([]Position, error)
}

// BrokerAPIHandler serves live broker portfolio data on :7002.
// Each request calls the broker API at runtime — not the local cache or DB.
//
// TODO: replace Store calls with live MooMoo/IBKR API calls once broker
// adapters are implemented in broker-manager.
type BrokerAPIHandler struct {
	store  brokerAPIStorer
	logger *slog.Logger
}

func NewBrokerAPIHandler(store *Store, logger *slog.Logger) *BrokerAPIHandler {
	return &BrokerAPIHandler{store: store, logger: logger}
}

func (h *BrokerAPIHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		OriginPatterns: []string{"*"},
	})
	if err != nil {
		h.logger.Error("broker-api accept", "err", err)
		return
	}
	defer conn.Close(websocket.StatusInternalError, "closing")

	ctx := r.Context()
	for {
		var req struct {
			Type      string `json:"type"`
			UserAlias string `json:"user_alias"`
		}
		if err := wsjson.Read(ctx, conn, &req); err != nil {
			h.logger.Info("broker-api connection closed", "err", err)
			return
		}

		if req.Type != "get_portfolio" {
			if err := wsjson.Write(ctx, conn, map[string]string{
				"type":  "error",
				"error": "unknown request type: " + req.Type,
			}); err != nil {
				return
			}
			continue
		}

		userAlias := req.UserAlias
		if userAlias == "" {
			userAlias = r.URL.Query().Get("user_alias")
		}

		acct, err := h.store.GetAccount(ctx, userAlias)
		if err != nil {
			h.logger.Error("broker-api get account", "user", userAlias, "err", err)
			if err := wsjson.Write(ctx, conn, map[string]string{"type": "error", "error": err.Error()}); err != nil {
				return
			}
			continue
		}
		positions, err := h.store.GetAllPositions(ctx, userAlias)
		if err != nil {
			h.logger.Error("broker-api get positions", "user", userAlias, "err", err)
			if err := wsjson.Write(ctx, conn, map[string]string{"type": "error", "error": err.Error()}); err != nil {
				return
			}
			continue
		}

		if err := wsjson.Write(ctx, conn, PortfolioSnapshot{Account: acct, Positions: positions}); err != nil {
			return
		}
	}
}
