package broker

func calculateCommission(fee FeeConfig, quantity, price float64) float64 {
	lots := quantity / 100.0 // 一手 100 单位
	return fee.CommissionPerLot*lots + price*quantity*fee.CommissionPct
}

func calculateCommissionPerUnit(fee FeeConfig, price float64) float64 {
	return fee.CommissionPerLot/100.0 + price*fee.CommissionPct
}

func applySlippage(price float64, action string, points float64) float64 {
	// 1 point = 0.01 (黄金)
	slip := points * 0.01
	if action == "BUY" {
		return price + slip
	}
	return price - slip
}
