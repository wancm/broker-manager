package broker

import "time"

// WebSocket message type constants
const (
	MsgPlaceOrder         = "place_order"
	MsgCancelOrder        = "cancel_order"
	MsgGetPortfolio       = "get_portfolio"
	MsgSubscribePortfolio = "subscribe_portfolio"
	MsgOrderAck           = "order_ack"
	MsgCancelAck          = "cancel_ack"
	MsgOrderUpdate        = "order_update"
	MsgSubscribeAck       = "subscribe_ack"
	MsgError              = "error"
)

// Order action constants (unexported — wire values owned here)
const (
	actionBuy  = "BUY"
	actionSell = "SELL"
)

// Order type constants (unexported)
const (
	orderTypeMarket = "MARKET"
	orderTypeLimit  = "LIMIT"
)

// Order status constants (unexported)
const (
	statusPending         = "PENDING"
	statusFilled          = "FILLED"
	statusPartiallyFilled = "PARTIALLY_FILLED"
	statusRejected        = "REJECTED"
	statusCancelled       = "CANCELLED"
)

// Tick 行情快照
type Tick struct {
	Symbol    string  `json:"symbol"`
	Bid       float64 `json:"bid"`
	Ask       float64 `json:"ask"`
	Timestamp int64   `json:"timestamp"`
}

// WSMessage 基础消息结构
type WSMessage struct {
	Type      string `json:"type"`
	RequestID string `json:"request_id,omitempty"`
	UserAlias string `json:"user_alias"`
}

// PlaceOrderRequest 下单请求
type PlaceOrderRequest struct {
	WSMessage
	Symbol     string  `json:"symbol"`
	Action     string  `json:"action"`
	OrderType  string  `json:"order_type"`
	Quantity   float64 `json:"quantity"`
	LimitPrice float64 `json:"limit_price,omitempty"`
}

// OrderUpdate 订单状态推送
type OrderUpdate struct {
	Type      string `json:"type"`
	UserAlias string `json:"user_alias"`
	Order     Order  `json:"order"`
}

// Order 订单模型
type Order struct {
	ID           int64     `json:"id"`
	UserAlias    string    `json:"user_alias"`
	Symbol       string    `json:"symbol"`
	Action       string    `json:"action"`
	OrderType    string    `json:"order_type"`
	Quantity     float64   `json:"quantity"`
	LimitPrice   float64   `json:"limit_price"`
	Status       string    `json:"status"`
	FilledQty    float64   `json:"filled_qty"`
	AvgFillPrice float64   `json:"avg_fill_price"`
	Commission   float64   `json:"commission"`
	CreatedAt    time.Time `json:"created_at"`
}

// AccountSnapshot 账户快照
type AccountSnapshot struct {
	Balance float64 `json:"balance"`
	Equity  float64 `json:"equity"`
}

// Position 持仓
type Position struct {
	Symbol   string  `json:"symbol"`
	Quantity float64 `json:"quantity"`
	AvgPrice float64 `json:"avg_price"`
}

// PortfolioSnapshot 投资组合快照
type PortfolioSnapshot struct {
	Account   AccountSnapshot `json:"account"`
	Positions []Position      `json:"positions"`
}

// 费用配置
type FeeConfig struct {
	CommissionPerLot float64
	CommissionPct    float64
	SpreadPoints     float64
	SlippagePoints   float64
}

type SimulationConfig struct {
	MaxVolumePerTick  float64
	EnablePartialFill bool
}

type Trade struct {
	OrderID    int64
	UserAlias  string
	Symbol     string
	Action     string
	Quantity   float64
	Price      float64
	Commission float64
}
