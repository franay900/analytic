package main

import (
	"context"
	"encoding/json"
	"fmt"
	"franay900.ru/analatic/internal/config"
	"franay900.ru/analatic/internal/domain"
	"franay900.ru/analatic/internal/kafka"
	"franay900.ru/analatic/internal/repository"
	"franay900.ru/analatic/internal/service"
	"github.com/joho/godotenv"
	"log"
	"net/http"
	"strconv"
)

func main() {

	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, using OS environment")
	}

	cfg := config.Load()

	ch, err := repository.NewClickHouse(cfg.ClickHouse)

	if err != nil {
		log.Fatal(err)
	}

	defer ch.Close()

	repo := repository.NewAdStatHourlyRepo(ch)

	svc := service.NewAdStatHourlyService(repo)

	consumer := kafka.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, svc)

	ctx := context.Background()

	go consumer.Start(ctx)

	mux := http.NewServeMux()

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
			fmt.Println("JSON decode error:", err)
			return
		}

		if err := svc.Insert(r.Context(), ad); err != nil {
			http.Error(w, "Failed to insert ad: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Inserted successfully"))
	})

	server := &http.Server{
		Addr:              ":" + cfg.HTTP.Port,
		Handler:           mux,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
	}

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

	log.Printf("Starting server on port %s", cfg.HTTP.Port)

	if err := server.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
