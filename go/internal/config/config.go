// Package config читает настройки из переменных окружения.
package config

import (
	"errors"
	"os"
	"strings"
)

// Config — настройки процесса.
type Config struct {
	DatabaseURL string
	ListenAddr  string
}

// Load читает окружение и проверяет только обязательные переменные (Н8).
func Load() (Config, error) {
	// Python-прод пишет DSN SQLAlchemy (postgresql+asyncpg://); pgx его не понимает.
	dsn := strings.Replace(os.Getenv("DATABASE_URL"), "postgresql+asyncpg://", "postgresql://", 1)
	if dsn == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	return Config{DatabaseURL: dsn, ListenAddr: ":8000"}, nil
}
