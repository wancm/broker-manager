package broker

import (
	"log/slog"
	"os"
)

func NewDefaultLogger() *slog.Logger {
	opts := handlerOpts()
	var handler slog.Handler
	if os.Getenv("LOG_FORMAT") == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		handler = slog.NewTextHandler(os.Stdout, opts)
	}
	return slog.New(handler)
}
