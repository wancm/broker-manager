package broker

import "os"

type Config struct {
	DBConn        string
	OrderPort     string // inbound order management (:7003)
	BrokerAPIPort string // inbound live broker portfolio query (:7002)
	BroadcastPort string // outbound order-update broadcast (:8000)
	MT5Addr       string // inbound mt5 raw TCP tick stream
}

func LoadConfig() Config {
	return Config{
		DBConn:        getEnv("BM_DB_CONN", "postgres://user:pass@localhost:5432/broker_db?sslmode=disable"),
		OrderPort:     getEnv("BM_ORDER_PORT", ":7003"),
		BrokerAPIPort: getEnv("BM_BROKER_API_PORT", ":7002"),
		BroadcastPort: getEnv("BM_BROADCAST_PORT", ":8000"),
		MT5Addr:       getEnv("BM_MT5_ADDR", "127.0.0.1:5001"),
	}
}

func getEnv(key, defaultValue string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultValue
}
