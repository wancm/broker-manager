package broker

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) GetFeeConfig(ctx context.Context, userAlias string) (FeeConfig, error) {
	var f FeeConfig
	err := s.pool.QueryRow(ctx,
		`SELECT commission_per_lot, commission_pct, spread_points, slippage_points
		 FROM fee_config WHERE user_alias=$1`, userAlias).Scan(
		&f.CommissionPerLot, &f.CommissionPct, &f.SpreadPoints, &f.SlippagePoints)
	if err != nil {
		if err == pgx.ErrNoRows {
			return FeeConfig{}, nil
		}
		return f, fmt.Errorf("get fee config for %s: %w", userAlias, err)
	}
	return f, nil
}

func (s *Store) GetSimulationConfig(ctx context.Context, symbol string) (SimulationConfig, error) {
	var sc SimulationConfig
	err := s.pool.QueryRow(ctx,
		`SELECT max_volume_per_tick, enable_partial_fill FROM simulation_config WHERE symbol=$1`,
		symbol).Scan(&sc.MaxVolumePerTick, &sc.EnablePartialFill)
	if err != nil {
		if err == pgx.ErrNoRows {
			return SimulationConfig{MaxVolumePerTick: 10, EnablePartialFill: true}, nil
		}
		return sc, fmt.Errorf("get simulation config for %s: %w", symbol, err)
	}
	return sc, nil
}

func (s *Store) GetAccount(ctx context.Context, userAlias string) (AccountSnapshot, error) {
	var a AccountSnapshot
	err := s.pool.QueryRow(ctx,
		`SELECT balance, equity FROM accounts WHERE user_alias=$1`, userAlias).Scan(&a.Balance, &a.Equity)
	if err != nil {
		return a, fmt.Errorf("get account for %s: %w", userAlias, err)
	}
	return a, nil
}

func (s *Store) UpdateAccount(ctx context.Context, userAlias string, balanceDelta float64) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE accounts SET balance = balance + $1, equity = balance + $1, updated_at = NOW() WHERE user_alias=$2`,
		balanceDelta, userAlias)
	if err != nil {
		return fmt.Errorf("update account for %s: %w", userAlias, err)
	}
	return nil
}

func (s *Store) GetPosition(ctx context.Context, userAlias, symbol string) (Position, error) {
	var p Position
	err := s.pool.QueryRow(ctx,
		`SELECT symbol, quantity, avg_price FROM positions WHERE user_alias=$1 AND symbol=$2`,
		userAlias, symbol).Scan(&p.Symbol, &p.Quantity, &p.AvgPrice)
	if err != nil {
		if err == pgx.ErrNoRows {
			return Position{Symbol: symbol, Quantity: 0, AvgPrice: 0}, nil
		}
		return p, fmt.Errorf("get position %s/%s: %w", userAlias, symbol, err)
	}
	return p, nil
}

func (s *Store) UpdatePosition(ctx context.Context, userAlias, symbol string, delta, price float64) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO positions (user_alias, symbol, quantity, avg_price)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (user_alias, symbol) DO UPDATE SET
		     quantity = positions.quantity + EXCLUDED.quantity,
		     avg_price = CASE WHEN positions.quantity + EXCLUDED.quantity = 0 THEN 0
		                     ELSE (positions.avg_price * positions.quantity + $4 * $3) / (positions.quantity + EXCLUDED.quantity)
		                END,
		     updated_at = NOW()`,
		userAlias, symbol, delta, price)
	if err != nil {
		return fmt.Errorf("update position %s/%s: %w", userAlias, symbol, err)
	}
	return nil
}

func (s *Store) GetAllPositions(ctx context.Context, userAlias string) ([]Position, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT symbol, quantity, avg_price FROM positions WHERE user_alias=$1 AND quantity != 0`, userAlias)
	if err != nil {
		return nil, fmt.Errorf("get all positions for %s: %w", userAlias, err)
	}
	defer rows.Close()
	var positions []Position
	for rows.Next() {
		var p Position
		if err := rows.Scan(&p.Symbol, &p.Quantity, &p.AvgPrice); err != nil {
			return nil, fmt.Errorf("scan position for %s: %w", userAlias, err)
		}
		positions = append(positions, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get all positions for %s: %w", userAlias, err)
	}
	return positions, nil
}

func (s *Store) InsertOrder(ctx context.Context, o *Order) (int64, error) {
	var id int64
	err := s.pool.QueryRow(ctx,
		`INSERT INTO orders (user_alias, symbol, action, order_type, quantity, limit_price, status, filled_qty, avg_fill_price, commission)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING id`,
		o.UserAlias, o.Symbol, o.Action, o.OrderType, o.Quantity, nullableFloat(o.LimitPrice), o.Status, o.FilledQty, o.AvgFillPrice, o.Commission,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert order for %s/%s: %w", o.UserAlias, o.Symbol, err)
	}
	return id, nil
}

func (s *Store) UpdateOrderFill(ctx context.Context, orderID int64, filledQty, avgPrice, commission float64, status string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE orders SET status=$1, filled_qty=$2, avg_fill_price=$3, commission=$4, updated_at=NOW() WHERE id=$5`,
		status, filledQty, avgPrice, commission, orderID)
	if err != nil {
		return fmt.Errorf("update order fill %d: %w", orderID, err)
	}
	return nil
}

func (s *Store) GetPendingOrdersBySymbol(ctx context.Context, symbol string) ([]Order, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, user_alias, symbol, action, order_type, quantity, limit_price, status, filled_qty, avg_fill_price, commission, created_at
		 FROM orders WHERE symbol=$1 AND status=$2`, symbol, statusPending)
	if err != nil {
		return nil, fmt.Errorf("get pending orders for %s: %w", symbol, err)
	}
	defer rows.Close()
	var orders []Order
	for rows.Next() {
		var o Order
		if err := rows.Scan(&o.ID, &o.UserAlias, &o.Symbol, &o.Action, &o.OrderType, &o.Quantity,
			&o.LimitPrice, &o.Status, &o.FilledQty, &o.AvgFillPrice, &o.Commission, &o.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan pending order for %s: %w", symbol, err)
		}
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get pending orders for %s: %w", symbol, err)
	}
	return orders, nil
}

func (s *Store) InsertTrade(ctx context.Context, trade Trade) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO trades (order_id, user_alias, symbol, action, quantity, price, commission) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		trade.OrderID, trade.UserAlias, trade.Symbol, trade.Action, trade.Quantity, trade.Price, trade.Commission)
	if err != nil {
		return fmt.Errorf("insert trade for order %d: %w", trade.OrderID, err)
	}
	return nil
}

func (s *Store) GetOrder(ctx context.Context, orderID int64) (Order, error) {
	var o Order
	err := s.pool.QueryRow(ctx,
		`SELECT id, user_alias, symbol, action, order_type, quantity, limit_price, status, filled_qty, avg_fill_price, commission, created_at
		 FROM orders WHERE id=$1`, orderID).Scan(
		&o.ID, &o.UserAlias, &o.Symbol, &o.Action, &o.OrderType, &o.Quantity,
		&o.LimitPrice, &o.Status, &o.FilledQty, &o.AvgFillPrice, &o.Commission, &o.CreatedAt)
	if err != nil {
		return o, fmt.Errorf("get order %d: %w", orderID, err)
	}
	return o, nil
}

func (s *Store) CancelOrder(ctx context.Context, orderID int64) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE orders SET status=$1, updated_at=NOW() WHERE id=$2 AND status=$3`,
		statusCancelled, orderID, statusPending)
	if err != nil {
		return fmt.Errorf("cancel order %d: %w", orderID, err)
	}
	return nil
}

func nullableFloat(v float64) interface{} {
	if v == 0 {
		return nil
	}
	return v
}
