package broker

import "time"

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
