package broker

import "os"

type Config struct {
	DBConn      string
	ServicePort string
	TickPort    string
}

func LoadConfig() Config {
	return Config{
		DBConn:      getEnv("BM_DB_CONN", "postgres://user:pass@localhost:5432/broker_db?sslmode=disable"),
		ServicePort: getEnv("BM_SERVICE_PORT", ":8085"),
		TickPort:    getEnv("BM_TICK_PORT", ":8086"),
	}
}

func getEnv(key, defaultValue string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultValue
}
