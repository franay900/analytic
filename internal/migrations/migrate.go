package migrations

import (
	"franay900.ru/analatic/internal/config"
	"log"

	chdriver "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/golang-migrate/migrate/v4"
	migrateclickhouse "github.com/golang-migrate/migrate/v4/database/clickhouse"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

func RunMigrations(cfg config.ClickHouseConfig, direction string, steps int) {

	conn := chdriver.OpenDB(&chdriver.Options{
		Addr: []string{cfg.Host + ":" + cfg.Port},
		Auth: chdriver.Auth{
			Database: cfg.Database,
			Username: cfg.User,
			Password: cfg.Password,
		},
	})
	defer conn.Close()

	driver, err := migrateclickhouse.WithInstance(conn, &migrateclickhouse.Config{})
	if err != nil {
		log.Fatalf("failed to create migrate driver: %v", err)
	}

	m, err := migrate.NewWithDatabaseInstance(
		"file://./migrations",
		"clickhouse",
		driver,
	)
	if err != nil {
		log.Fatalf("failed to create migrate instance: %v", err)
	}

	switch direction {
	case "up":
		err = m.Up()

	case "down":
		if steps == 0 {
			err = m.Down()
		} else {
			err = m.Steps(-steps)
		}

	default:
		log.Fatalf("unknown migration direction: %s", direction)
	}

	if err != nil && err != migrate.ErrNoChange {
		log.Fatalf("migration failed: %v", err)
	}

	log.Println("migrations executed successfully")
}
