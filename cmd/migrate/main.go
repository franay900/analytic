package main

import (
	"flag"
	"fmt"
	"franay900.ru/analatic/internal/config"
	"github.com/joho/godotenv"
	"log"

	"franay900.ru/analatic/internal/migrations"
)

func main() {

	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, using OS environment")
	}

	cfg := config.Load()
	fmt.Println()
	direction := flag.String("direction", "up", "up|down")
	steps := flag.Int("steps", 0, "how many migrations rollback (only for down)")

	flag.Parse()

	log.Printf("migration direction=%s steps=%d", *direction, *steps)

	migrations.RunMigrations(cfg.ClickHouse, *direction, *steps)
}
