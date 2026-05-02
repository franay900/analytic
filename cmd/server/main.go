package main

import (
	"context"
	"encoding/json"
	"fmt"
	"franay900.ru/analatic/internal/config"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/kafka"
	"franay900.ru/analatic/internal/logger"
	"franay900.ru/analatic/internal/metrics"
	"franay900.ru/analatic/internal/repository"
	"franay900.ru/analatic/internal/service"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, using OS environment")
	}

	cfg := config.Load()

	// ── Logger ───────────────────────────────────────────────────────────────
	appLog, logCloser, err := logger.New(logger.Config{
		Level:     cfg.Log.Level,
		Format:    cfg.Log.Format,
		FilePath:  cfg.Log.FilePath,
		AddSource: cfg.Log.AddSource,
	})
	if err != nil {
		log.Fatalf("failed to initialize logger: %v", err)
	}
	defer logCloser.Close()

	appLog.Info("logger initialized",
		slog.String("level", cfg.Log.Level),
		slog.String("format", cfg.Log.Format),
		slog.String("file", cfg.Log.FilePath),
	)

	// ── ClickHouse ───────────────────────────────────────────────────────────
	ch, err := repository.NewClickHouse(cfg.ClickHouse, appLog)
	if err != nil {
		appLog.Error("failed to connect to ClickHouse", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer ch.Close()

	// ── Repository / Service ─────────────────────────────────────────────────
	repo := repository.NewAdStatHourlyRepo(ch, appLog)
	svc := service.NewAdStatHourlyService(repo, appLog)

	// ── Kafka Consumer ───────────────────────────────────────────────────────
	consumer := kafka.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, svc, appLog)
	ctx := context.Background()
	go consumer.Start(ctx)

	// ── HTTP Handlers ────────────────────────────────────────────────────────
	mux := http.NewServeMux()

	// Prometheus metrics endpoint — NOT wrapped in httpLogger to avoid noise
	mux.Handle("/metrics", promhttp.Handler())

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	mux.HandleFunc("/ads/hourly", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var ad domain.AdStatHourly
		if err := json.NewDecoder(r.Body).Decode(&ad); err != nil {
			http.Error(w, "Invalid request body", http.StatusBadRequest)
			appLog.Warn("invalid JSON in /ads/hourly",
				slog.String("error", err.Error()),
				slog.String("remote_addr", r.RemoteAddr),
			)
			return
		}

		if err := svc.Insert(r.Context(), ad); err != nil {
			http.Error(w, "Failed to insert ad: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "Inserted successfully")
	})

	mux.HandleFunc("/ads/stats", func(w http.ResponseWriter, r *http.Request) {
		cabinetStr := r.URL.Query().Get("cabinet_id")
		if cabinetStr == "" {
			http.Error(w, "cabinet_id is required", http.StatusBadRequest)
			return
		}

		cabinetID, err := strconv.ParseUint(cabinetStr, 10, 64)
		if err != nil {
			http.Error(w, "invalid cabinet_id", http.StatusBadRequest)
			return
		}

		stats, err := svc.GetStatsByCabinet(r.Context(), cabinetID)
		if err != nil {
			http.Error(w, "failed to get stats: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(stats)
	})

	server := &http.Server{
		Addr:              ":" + cfg.HTTP.Port,
		Handler:           httpLogger(appLog, mux),
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
	}

	appLog.Info("HTTP server starting", slog.String("addr", server.Addr))

	if err := server.ListenAndServe(); err != nil {
		appLog.Error("HTTP server stopped", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

// httpLogger logs every HTTP request and records Prometheus metrics.
func httpLogger(log *slog.Logger, next http.Handler) http.Handler {
	log = log.With(slog.String("component", "http"))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Don't log/metric the metrics scrape endpoint itself
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		rw := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		next.ServeHTTP(rw, r)

		elapsed := time.Since(start)
		statusStr := strconv.Itoa(rw.statusCode)

		metrics.HTTPRequestsTotal.WithLabelValues(r.Method, r.URL.Path, statusStr).Inc()
		metrics.HTTPRequestDuration.WithLabelValues(r.Method, r.URL.Path).Observe(elapsed.Seconds())

		log.Info("request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.String("query", r.URL.RawQuery),
			slog.Int("status", rw.statusCode),
			slog.Duration("latency", elapsed),
			slog.String("remote_addr", r.RemoteAddr),
			slog.String("user_agent", r.UserAgent()),
		)
	})
}

// responseWriter wraps http.ResponseWriter to capture the status code.
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
