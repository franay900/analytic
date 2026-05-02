package config

import (
	"log"
	"os"
	"strings"
	"time"
)

type Config struct {
	HTTP       HTTPConfig
	ClickHouse ClickHouseConfig
	Kafka      KafkaConfig
	Log        LogConfig
}

type LogConfig struct {
	// Level: debug, info, warn, error (default: info)
	Level string
	// Format: json, text (default: text for local, json for prod)
	Format string
	// FilePath: absolute path to log file.
	// Example: /var/log/analytic/app.log
	// Empty = stdout only.
	FilePath string
	// AddSource adds source file:line to every log record.
	AddSource bool
}

type HTTPConfig struct {
	Port              string
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	ReadHeaderTimeout time.Duration
}

type ClickHouseConfig struct {
	Host     string
	Port     string
	Database string
	User     string
	Password string
}

type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

func Load() *Config {
	readTimeout := parseDuration(getEnv("HTTP_READ_TIMEOUT", "5s"))
	writeTimeout := parseDuration(getEnv("HTTP_WRITE_TIMEOUT", "5s"))
	readHeaderTimeout := parseDuration(getEnv("HTTP_READ_HEADER_TIMEOUT", "5s"))

	httpCfg := HTTPConfig{
		Port:              getEnv("PORT", "8080"),
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	chCfg := ClickHouseConfig{
		Host:     getEnv("CH_HOST", "localhost"),
		Port:     getEnv("CH_PORT", "9000"),
		Database: getEnv("CH_DATABASE", "analytics"),
		User:     getEnv("CH_USER", "default"),
		Password: getEnv("CH_PASSWORD", ""),
	}

	kafkaCfg := KafkaConfig{
		Brokers: []string{getEnv("KAFKA_BROKER", "localhost:9092")},
		Topic:   getEnv("KAFKA_TOPIC", "ads"),
		GroupID: getEnv("KAFKA_GROUP_ID", "ads-consumer-group"),
	}

	logCfg := LogConfig{
		Level:     getEnv("LOG_LEVEL", "info"),
		Format:    getEnv("LOG_FORMAT", "text"),
		FilePath:  getEnv("LOG_FILE", ""),
		AddSource: strings.ToLower(getEnv("LOG_ADD_SOURCE", "false")) == "true",
	}

	return &Config{
		HTTP:       httpCfg,
		ClickHouse: chCfg,
		Kafka:      kafkaCfg,
		Log:        logCfg,
	}
}

// вспомогательная функция для парсинга duration
func parseDuration(val string) time.Duration {
	dur, err := time.ParseDuration(val)
	if err != nil {
		log.Fatalf("invalid duration value: %s, error: %v", val, err)
	}
	return dur
}

func getEnv(key, defaultVal string) string {
	val := os.Getenv(key)
	if val == "" {
		return defaultVal
	}
	return val
}
