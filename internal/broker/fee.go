package broker

const (
	lotSize    = 100.0 // units per lot
	pointValue = 0.01  // 黄金: 1 point = $0.01
)

func calculateCommission(fee FeeConfig, quantity, price float64) float64 {
	lots := quantity / lotSize
	return fee.CommissionPerLot*lots + price*quantity*fee.CommissionPct
}

func calculateCommissionPerUnit(fee FeeConfig, price float64) float64 {
	return fee.CommissionPerLot/lotSize + price*fee.CommissionPct
}

func applySlippage(price float64, action string, points float64) float64 {
	slip := points * pointValue
	if action == actionBuy {
		return price + slip
	}
	return price - slip
}
