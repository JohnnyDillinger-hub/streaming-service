package logging

import (
	"log/slog"
	"os"
)

// NewJSONLogger creates a JSON logger suitable for Loki/Promtail.
// It writes to stdout.
func NewJSONLogger(service string) *slog.Logger {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	l := slog.New(h)
	if service != "" {
		l = l.With("service", service)
	}
	return l
}
