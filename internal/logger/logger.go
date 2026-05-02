package logger

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// Config holds logger configuration.
type Config struct {
	// Level: debug, info, warn, error
	Level string
	// Format: json, text
	Format string
	// FilePath: path to log file. Empty means stdout only.
	FilePath string
	// AddSource adds source file/line to each log record.
	AddSource bool
}

// New creates a new *slog.Logger based on Config.
// If FilePath is set, logs are written to both the file (JSON) and stdout (text).
// If FilePath is empty, logs go to stdout in the requested format.
func New(cfg Config) (*slog.Logger, io.Closer, error) {
	level := parseLevel(cfg.Level)

	var (
		handlers []slog.Handler
		closer   io.Closer = nopCloser{}
	)

	if cfg.FilePath != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.FilePath), 0o755); err != nil {
			return nil, nil, err
		}

		f, err := os.OpenFile(cfg.FilePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, nil, err
		}
		closer = f

		// File always gets JSON for structured querying (e.g. Loki, Vector).
		fileHandler := slog.NewJSONHandler(f, &slog.HandlerOptions{
			Level:     level,
			AddSource: cfg.AddSource,
		})
		handlers = append(handlers, fileHandler)
	}

	// Stdout handler.
	var stdoutHandler slog.Handler
	if strings.ToLower(cfg.Format) == "json" {
		stdoutHandler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level:     level,
			AddSource: cfg.AddSource,
		})
	} else {
		stdoutHandler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			Level:     level,
			AddSource: cfg.AddSource,
		})
	}
	handlers = append(handlers, stdoutHandler)

	var handler slog.Handler
	if len(handlers) == 1 {
		handler = handlers[0]
	} else {
		handler = &multiHandler{handlers: handlers}
	}

	logger := slog.New(handler)
	slog.SetDefault(logger)

	return logger, closer, nil
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// nopCloser satisfies io.Closer for the stdout-only case.
type nopCloser struct{}

func (nopCloser) Close() error { return nil }
