package broker

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// orderStorer is the subset of Store methods consumed by OrderEngine.
type orderStorer interface {
	GetFeeConfig(ctx context.Context, userAlias string) (FeeConfig, error)
	GetSimulationConfig(ctx context.Context, symbol string) (SimulationConfig, error)
	GetAccount(ctx context.Context, userAlias string) (AccountSnapshot, error)
	UpdateAccount(ctx context.Context, userAlias string, balanceDelta float64) error
	GetPosition(ctx context.Context, userAlias, symbol string) (Position, error)
	UpdatePosition(ctx context.Context, userAlias, symbol string, delta, price float64) error
	InsertOrder(ctx context.Context, o *Order) (int64, error)
	UpdateOrderFill(ctx context.Context, orderID int64, filledQty, avgPrice, commission float64, status string) error
	GetPendingOrdersBySymbol(ctx context.Context, symbol string) ([]Order, error)
	InsertTrade(ctx context.Context, trade Trade) error
	GetOrder(ctx context.Context, orderID int64) (Order, error)
	CancelOrder(ctx context.Context, orderID int64) error
}

// WSHub 管理 WebSocket 连接，负责向指定用户推送消息
type WSHub struct {
	mu     sync.Mutex
	conns  map[string]map[*websocket.Conn]bool
	logger *slog.Logger
}

func NewWSHub(logger *slog.Logger) *WSHub {
	return &WSHub{
		conns:  make(map[string]map[*websocket.Conn]bool),
		logger: logger,
	}
}

func (h *WSHub) Add(userAlias string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conns[userAlias] == nil {
		h.conns[userAlias] = make(map[*websocket.Conn]bool)
	}
	h.conns[userAlias][conn] = true
}

func (h *WSHub) Remove(userAlias string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.conns[userAlias], conn)
}

func (h *WSHub) SendToUser(userAlias string, msg interface{}) {
	h.mu.Lock()
	snapshot := make([]*websocket.Conn, 0, len(h.conns[userAlias]))
	for conn := range h.conns[userAlias] {
		snapshot = append(snapshot, conn)
	}
	h.mu.Unlock()
	for _, conn := range snapshot {
		if err := wsjson.Write(context.Background(), conn, msg); err != nil {
			h.logger.Warn("push to user failed", "user", userAlias, "err", err)
		}
	}
}

// BroadcastHub pushes order updates to all subscribers on :8000.
type BroadcastHub struct {
	mu     sync.Mutex
	conns  map[*websocket.Conn]bool
	logger *slog.Logger
}

func NewBroadcastHub(logger *slog.Logger) *BroadcastHub {
	return &BroadcastHub{conns: make(map[*websocket.Conn]bool), logger: logger}
}

func (b *BroadcastHub) Add(conn *websocket.Conn) {
	b.mu.Lock()
	b.conns[conn] = true
	b.mu.Unlock()
}

func (b *BroadcastHub) Remove(conn *websocket.Conn) {
	b.mu.Lock()
	delete(b.conns, conn)
	b.mu.Unlock()
}

func (b *BroadcastHub) Broadcast(msg interface{}) {
	b.mu.Lock()
	snapshot := make([]*websocket.Conn, 0, len(b.conns))
	for conn := range b.conns {
		snapshot = append(snapshot, conn)
	}
	b.mu.Unlock()
	for _, conn := range snapshot {
		if err := wsjson.Write(context.Background(), conn, msg); err != nil {
			b.logger.Warn("broadcast failed", "err", err)
		}
	}
}

// OrderEngine 订单执行引擎
type OrderEngine struct {
	store         orderStorer
	wsHub         *WSHub
	broadcastHub  *BroadcastHub
	logger        *slog.Logger
	priceCache    sync.Map // symbol -> Tick
}

func NewOrderEngine(store *Store, wsHub *WSHub, broadcastHub *BroadcastHub, logger *slog.Logger) *OrderEngine {
	return &OrderEngine{
		store:        store,
		wsHub:        wsHub,
		broadcastHub: broadcastHub,
		logger:       logger,
	}
}

// UpdatePrice caches the latest tick for a symbol.
func (e *OrderEngine) UpdatePrice(symbol string, tick Tick) {
	e.priceCache.Store(symbol, tick)
}

func (e *OrderEngine) getTick(symbol string) (Tick, bool) {
	v, ok := e.priceCache.Load(symbol)
	if !ok {
		return Tick{}, false
	}
	return v.(Tick), true
}

func orderPrice(action string, tick Tick, slippage float64) float64 {
	if action == actionBuy {
		return applySlippage(tick.Ask, actionBuy, slippage)
	}
	return applySlippage(tick.Bid, actionSell, slippage)
}

// PlaceOrder 处理下单请求，市价单立即成交，限价单挂起
func (e *OrderEngine) PlaceOrder(ctx context.Context, req PlaceOrderRequest) (*Order, error) {
	feeCfg, err := e.store.GetFeeConfig(ctx, req.UserAlias)
	if err != nil {
		return nil, err
	}

	order := &Order{
		UserAlias:  req.UserAlias,
		Symbol:     req.Symbol,
		Action:     req.Action,
		OrderType:  req.OrderType,
		Quantity:   req.Quantity,
		LimitPrice: req.LimitPrice,
		Status:     statusPending,
	}
	id, err := e.store.InsertOrder(ctx, order)
	if err != nil {
		return nil, err
	}
	order.ID = id

	if order.OrderType == orderTypeMarket {
		tick, ok := e.getTick(order.Symbol)
		if !ok {
			e.logger.Warn("no market price, market order pending", "symbol", order.Symbol)
			return order, nil
		}
		if err := e.fillMarketOrder(ctx, order, tick, feeCfg); err != nil {
			e.logger.Error("fill market order", "orderID", order.ID, "err", err)
			if err2 := e.store.UpdateOrderFill(ctx, order.ID, 0, 0, 0, statusRejected); err2 != nil {
				e.logger.Error("mark order rejected", "orderID", order.ID, "err", err2)
			}
			order.Status = statusRejected
			update := OrderUpdate{Type: MsgOrderUpdate, UserAlias: req.UserAlias, Order: *order}
			e.wsHub.SendToUser(req.UserAlias, update)
			e.broadcastHub.Broadcast(update)
			return order, nil
		}
	}
	return order, nil
}

// fillMarketOrder 执行市价成交（支持部分成交）
func (e *OrderEngine) fillMarketOrder(ctx context.Context, order *Order, tick Tick, feeCfg FeeConfig) error {
	simCfg, _ := e.store.GetSimulationConfig(ctx, order.Symbol)
	price := orderPrice(order.Action, tick, feeCfg.SlippagePoints)
	if price <= 0 {
		return fmt.Errorf("invalid price")
	}

	maxVolumeThisTick := simCfg.MaxVolumePerTick
	if !simCfg.EnablePartialFill {
		maxVolumeThisTick = order.Quantity
	}

	// 计算可用资金或持仓限制
	var maxAffordable float64
	if order.Action == actionBuy {
		acct, err := e.store.GetAccount(ctx, order.UserAlias)
		if err != nil {
			return err
		}
		unitCost := price + calculateCommissionPerUnit(feeCfg, price)
		maxAffordable = acct.Balance / unitCost
	} else {
		pos, err := e.store.GetPosition(ctx, order.UserAlias, order.Symbol)
		if err != nil {
			return err
		}
		maxAffordable = pos.Quantity
	}

	fillQty := math.Min(order.Quantity, math.Min(maxVolumeThisTick, maxAffordable))
	if fillQty <= 0 {
		return fmt.Errorf("cannot fill order: insufficient resources")
	}

	commission := calculateCommission(feeCfg, fillQty, price)

	status := statusFilled
	if fillQty < order.Quantity {
		status = statusPartiallyFilled
	}
	if err := e.store.UpdateOrderFill(ctx, order.ID, fillQty, price, commission, status); err != nil {
		return err
	}
	order.FilledQty = fillQty
	order.AvgFillPrice = price
	order.Commission = commission
	order.Status = status

	trade := Trade{
		OrderID:    order.ID,
		UserAlias:  order.UserAlias,
		Symbol:     order.Symbol,
		Action:     order.Action,
		Quantity:   fillQty,
		Price:      price,
		Commission: commission,
	}
	if err := e.store.InsertTrade(ctx, trade); err != nil {
		return err
	}

	var delta float64
	if order.Action == actionBuy {
		delta = fillQty
	} else {
		delta = -fillQty
	}
	if err := e.store.UpdatePosition(ctx, order.UserAlias, order.Symbol, delta, price); err != nil {
		return err
	}

	cashFlow := 0.0
	if order.Action == actionBuy {
		cashFlow = -(price*fillQty + commission)
	} else {
		cashFlow = price*fillQty - commission
	}
	if err := e.store.UpdateAccount(ctx, order.UserAlias, cashFlow); err != nil {
		return err
	}

	update := OrderUpdate{Type: MsgOrderUpdate, UserAlias: order.UserAlias, Order: *order}
	e.wsHub.SendToUser(order.UserAlias, update)
	e.broadcastHub.Broadcast(update)
	return nil
}

// ProcessPendingOrders 处理挂单（每次行情Tick时调用）
func (e *OrderEngine) ProcessPendingOrders(ctx context.Context, symbol string) error {
	orders, err := e.store.GetPendingOrdersBySymbol(ctx, symbol)
	if err != nil {
		return err
	}
	tick, ok := e.getTick(symbol)
	if !ok {
		return nil
	}
	for _, order := range orders {
		if order.OrderType == orderTypeLimit {
			shouldFill := false
			if order.Action == actionBuy && order.LimitPrice >= tick.Ask {
				shouldFill = true
			} else if order.Action == actionSell && order.LimitPrice <= tick.Bid {
				shouldFill = true
			}
			if shouldFill {
				feeCfg, err := e.store.GetFeeConfig(ctx, order.UserAlias)
				if err != nil {
					e.logger.Warn("get fee config for limit order", "user", order.UserAlias, "err", err)
					continue
				}
				if err := e.fillMarketOrder(ctx, &order, tick, feeCfg); err != nil {
					e.logger.Warn("fill limit order", "orderID", order.ID, "err", err)
				}
			}
		}
	}
	return nil
}

// CancelOrder 取消挂单
func (e *OrderEngine) CancelOrder(ctx context.Context, orderID int64) error {
	order, err := e.store.GetOrder(ctx, orderID)
	if err != nil {
		return err
	}
	if order.Status == statusPending {
		if err := e.store.CancelOrder(ctx, orderID); err != nil {
			return err
		}
		order.Status = statusCancelled
		update := OrderUpdate{Type: MsgOrderUpdate, UserAlias: order.UserAlias, Order: order}
		e.wsHub.SendToUser(order.UserAlias, update)
		e.broadcastHub.Broadcast(update)
	}
	return nil
}
