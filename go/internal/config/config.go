// Package config читает настройки из переменных окружения (имена — как у Python-прода).
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config — настройки процесса.
type Config struct {
	DatabaseURL      string
	Webhook          string // путь приёма, WEBHOOK
	AuthEnabled      bool
	AuthToken        string
	MaxBodyBytes     int64
	InboxConcurrency int
	ExportDBURL      string
	ListmonkListIDs  []int64
}

// Load читает окружение и проверяет только обязательные переменные (Н8).
func Load() (Config, error) {
	c := Config{AuthToken: os.Getenv("WEBHOOK_AUTH_TOKEN")}
	var err error
	if c.DatabaseURL, err = dsn("DATABASE_URL"); err != nil {
		return Config{}, err
	}
	if c.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	if c.ExportDBURL, err = dsn("EXPORT_DB_URL"); err != nil {
		return Config{}, err
	}
	if c.Webhook, err = webhookPath(os.Getenv("WEBHOOK")); err != nil {
		return Config{}, err
	}
	if c.AuthEnabled, err = parseBool(env("WEBHOOK_AUTH_ENABLED", "true")); err != nil {
		return Config{}, fmt.Errorf("WEBHOOK_AUTH_ENABLED: %w", err)
	}
	if c.MaxBodyBytes, err = strconv.ParseInt(env("WEBHOOK_MAX_BODY_BYTES", "1000000"), 10, 64); err != nil {
		return Config{}, fmt.Errorf("WEBHOOK_MAX_BODY_BYTES: %w", err)
	}
	if c.InboxConcurrency, err = strconv.Atoi(env("WEBHOOK_INBOX_MAX_CONCURRENCY", "4")); err != nil {
		return Config{}, fmt.Errorf("WEBHOOK_INBOX_MAX_CONCURRENCY: %w", err)
	}
	// Как parse_list_ids: нечисловые куски молча пропускаются.
	for _, part := range strings.Split(os.Getenv("LISTMONK_LIST_IDS"), ",") {
		if id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64); err == nil {
			c.ListmonkListIDs = append(c.ListmonkListIDs, id)
		}
	}
	return c, nil
}

// dsn читает строку подключения: Python-прод пишет DSN SQLAlchemy (postgresql+asyncpg://),
// pgx его не понимает. Ошибка разбора не содержит самой строки — в ней пароль.
func dsn(key string) (string, error) {
	v := strings.TrimSpace(os.Getenv(key))
	for _, driver := range []string{"postgresql+asyncpg://", "postgres+asyncpg://"} {
		if rest, ok := strings.CutPrefix(v, driver); ok {
			v = "postgresql://" + rest
		}
	}
	if v == "" {
		return "", nil
	}
	if _, err := pgxpool.ParseConfig(v); err != nil {
		return "", fmt.Errorf("%s: invalid connection string", key)
	}
	return v, nil
}

// webhookPath — как app/main.py: strip, пусто → /webhook, ведущий слэш. Символы шаблонов
// ServeMux ({, }, пробел) и путь "/" отвергаются явно, а не ломают маршруты.
func webhookPath(v string) (string, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		v = "/webhook"
	}
	if !strings.HasPrefix(v, "/") {
		v = "/" + v
	}
	if v == "/" || strings.HasSuffix(v, "/") || strings.ContainsAny(v, "{} \t?#%") {
		return "", fmt.Errorf("WEBHOOK: unsupported path %q", v)
	}
	return v, nil
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

// parseBool принимает те же значения, что pydantic.
func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on", "t", "y":
		return true, nil
	case "0", "false", "no", "off", "f", "n":
		return false, nil
	}
	return false, fmt.Errorf("invalid bool %q", s)
}
