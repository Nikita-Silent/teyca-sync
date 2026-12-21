// Package config читает настройки из переменных окружения (имена — как у Python-прода).
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config — настройки процесса.
type Config struct {
	DatabaseURL       string
	Webhook           string // путь приёма, WEBHOOK
	AuthToken         string // WEBHOOK_AUTH_TOKEN, не короче minTokenLen; выключить проверку нельзя
	ServiceAddr       string // SERVICE_ADDR: служебный порт /health, /ready, /live
	MaxBodyBytes      int64
	InboxConcurrency  int
	ExportDBURL       string
	ListmonkListIDs   []int64
	TeycaBaseURL      string
	TeycaToken        string
	TeycaAPIKey       string
	TeycaLimits       [4]int // в секунду, минуту, час, сутки
	ListmonkURL       string
	ListmonkUser      string
	ListmonkPassword  string
	ListmonkTimeout   time.Duration
	ConsentBonus      string        // CONSENT_BONUS_AMOUNT, как его отправляет Python: str(Decimal)
	PendingMaxAge     time.Duration // порог возраста самой старой задачи outbox для /health (Н2)
	InboxMaxAge       time.Duration // то же для webhook_inbox, INBOX_PENDING_MAX_AGE_SECONDS
	DeadWindow        time.Duration // dead за это время — /health красный, HEALTH_DEAD_WINDOW_SECONDS
	ConsentInterval   time.Duration // CONSENT_SYNC_INTERVAL_SECONDS
	ReconcileInterval time.Duration // LISTMONK_RECONCILE_INTERVAL_SECONDS
	SyncBatchSize     int           // CONSENT_SYNC_BATCH_SIZE, общий для consent-sync и reconcile
}

var bonusAmount = regexp.MustCompile(`^([1-9][0-9]*(\.[0-9]+)?|0\.[0-9]*[1-9][0-9]*)$`)

// Load читает настройки serve и проверяет только обязательные переменные (Н8).
func Load() (Config, error) {
	c := Config{
		AuthToken:        os.Getenv("WEBHOOK_AUTH_TOKEN"),
		TeycaBaseURL:     env("TEYCA_BASE_URL", "https://api.teyca.ru"),
		TeycaToken:       os.Getenv("TEYCA_TOKEN"),
		TeycaAPIKey:      os.Getenv("TEYCA_API_KEY"),
		ListmonkURL:      os.Getenv("LISTMONK_URL"),
		ListmonkUser:     os.Getenv("LISTMONK_USER"),
		ListmonkPassword: os.Getenv("LISTMONK_PASSWORD"),
		ConsentBonus:     strings.TrimSpace(env("CONSENT_BONUS_AMOUNT", "100.0")),
	}
	var err error
	if c.DatabaseURL, err = DatabaseURL(); err != nil {
		return Config{}, err
	}
	if c.ExportDBURL, err = dsn("EXPORT_DB_URL"); err != nil {
		return Config{}, err
	}
	if c.Webhook, err = webhookPath(os.Getenv("WEBHOOK")); err != nil {
		return Config{}, err
	}
	// Тексты ошибок — имя параметра и причина, без значения (в нём может оказаться секрет).
	// Выключать проверку webhook больше нельзя: оставшееся в окружении false — ошибка, а не тихий обход.
	if v := os.Getenv("WEBHOOK_AUTH_ENABLED"); v != "" {
		if on, err := parseBool(v); err != nil || !on {
			return Config{}, errors.New("WEBHOOK_AUTH_ENABLED: removed, webhook auth is always on; unset it")
		}
	}
	c.ServiceAddr = ServiceAddr()
	if _, _, err := net.SplitHostPort(c.ServiceAddr); err != nil {
		return Config{}, errors.New("SERVICE_ADDR: must be host:port")
	}
	for _, u := range []struct{ name, val string }{{"TEYCA_BASE_URL", c.TeycaBaseURL}, {"LISTMONK_URL", c.ListmonkURL}} {
		if err := checkURL(u.val); err != nil {
			return Config{}, fmt.Errorf("%s: %w", u.name, err)
		}
	}
	if c.MaxBodyBytes, err = strconv.ParseInt(env("WEBHOOK_MAX_BODY_BYTES", "1000000"), 10, 64); err != nil {
		return Config{}, errors.New("WEBHOOK_MAX_BODY_BYTES: not an integer")
	}
	if c.InboxConcurrency, err = strconv.Atoi(env("WEBHOOK_INBOX_MAX_CONCURRENCY", "4")); err != nil {
		return Config{}, errors.New("WEBHOOK_INBOX_MAX_CONCURRENCY: not an integer")
	}
	for i, kv := range [][2]string{{"TEYCA_RATE_LIMIT_PER_SECOND", "5"}, {"TEYCA_RATE_LIMIT_PER_MINUTE", "50"},
		{"TEYCA_RATE_LIMIT_PER_HOUR", "500"}, {"TEYCA_RATE_LIMIT_PER_DAY", "5000"}} {
		if c.TeycaLimits[i], err = strconv.Atoi(env(kv[0], kv[1])); err != nil {
			return Config{}, fmt.Errorf("%s: not an integer", kv[0])
		}
		if c.TeycaLimits[i] < 2 { // суммы слияния: GET и PUT подряд должны помещаться в окно
			return Config{}, fmt.Errorf("%s: must be at least 2", kv[0])
		}
	}
	// Простая десятичная запись без ведущих нулей: тогда str(Decimal) в Python совпадает с текстом.
	if !bonusAmount.MatchString(c.ConsentBonus) {
		return Config{}, errors.New("CONSENT_BONUS_AMOUNT: must be a positive decimal like 100.0")
	}
	for _, kv := range []struct {
		name, def string
		dst       *time.Duration
	}{{"LISTMONK_REQUEST_TIMEOUT_SECONDS", "15", &c.ListmonkTimeout}, {"OUTBOX_PENDING_MAX_AGE_SECONDS", "3600", &c.PendingMaxAge},
		{"INBOX_PENDING_MAX_AGE_SECONDS", "900", &c.InboxMaxAge}, {"HEALTH_DEAD_WINDOW_SECONDS", "86400", &c.DeadWindow},
		{"CONSENT_SYNC_INTERVAL_SECONDS", "3600", &c.ConsentInterval}, {"LISTMONK_RECONCILE_INTERVAL_SECONDS", "300", &c.ReconcileInterval}} {
		f, err := strconv.ParseFloat(env(kv.name, kv.def), 64)
		if err != nil || f <= 0 || f > 1e9 {
			return Config{}, fmt.Errorf("%s: must be a positive number of seconds", kv.name)
		}
		*kv.dst = time.Duration(f * float64(time.Second))
	}
	if c.SyncBatchSize, err = strconv.Atoi(env("CONSENT_SYNC_BATCH_SIZE", "500")); err != nil {
		return Config{}, errors.New("CONSENT_SYNC_BATCH_SIZE: not an integer")
	}
	c.SyncBatchSize = max(1, c.SyncBatchSize) // как max(1, consent_sync_batch_size)
	// Без них serve бесполезен: проверка при старте, все пропуски одним списком (значения не выводятся).
	var missing []string
	for _, kv := range [][2]string{{"TEYCA_TOKEN", c.TeycaToken}, {"TEYCA_API_KEY", c.TeycaAPIKey}} {
		if strings.TrimSpace(kv[1]) == "" {
			missing = append(missing, kv[0])
		}
	}
	if strings.TrimSpace(c.AuthToken) == "" {
		missing = append(missing, "WEBHOOK_AUTH_TOKEN")
	}
	if len(missing) > 0 {
		return Config{}, fmt.Errorf("required: %s", strings.Join(missing, ", "))
	}
	if len(c.AuthToken) < minTokenLen {
		return Config{}, fmt.Errorf("WEBHOOK_AUTH_TOKEN: must be at least %d characters (e.g. openssl rand -hex 32)", minTokenLen)
	}
	// Адрес публикации публичного порта на хосте (compose): LAN-IP, на который ходит reverse proxy.
	// Обязателен и конкретен: 0.0.0.0 открыл бы webhook без TLS всему, что видит хост.
	if err := checkBind(os.Getenv("TEYCA_SYNC_HTTP_BIND")); err != nil {
		return Config{}, fmt.Errorf("TEYCA_SYNC_HTTP_BIND: %w", err)
	}
	if v := os.Getenv("TEYCA_SYNC_SERVICE_BIND"); v != "" { // compose.monitor.yaml: публикация служебного порта
		if err := checkBind(v); err != nil {
			return Config{}, fmt.Errorf("TEYCA_SYNC_SERVICE_BIND: %w", err)
		}
	}
	// Как parse_list_ids: нечисловые куски молча пропускаются.
	for _, part := range strings.Split(os.Getenv("LISTMONK_LIST_IDS"), ",") {
		if id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64); err == nil {
			c.ListmonkListIDs = append(c.ListmonkListIDs, id)
		}
	}
	return c, nil
}

// minTokenLen — минимальная длина токена webhook: случайный токен, не пароль из словаря.
const minTokenLen = 32

// ServiceAddr — адрес служебного порта (SERVICE_ADDR). По умолчанию loopback внутри контейнера: его видит
// только healthcheck контейнера; для Uptime Kuma — 0.0.0.0:8001 и публикация на LAN-IP (README).
func ServiceAddr() string { return env("SERVICE_ADDR", "127.0.0.1:8001") }

// checkBind — IP:port хоста для публичного порта: обязателен, IP конкретный (не 0.0.0.0 и не ::).
func checkBind(v string) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(v))
	ip := net.ParseIP(host)
	if err != nil || port == "" || ip == nil {
		return errors.New("required: LAN-IP:port of this host, e.g. 192.168.1.10:8000")
	}
	if ip.IsUnspecified() {
		return errors.New("0.0.0.0 and :: are not allowed: set the LAN-IP the reverse proxy connects to")
	}
	return nil
}

// checkURL — адрес внешнего API: только https://. http:// — лишь loopback, имя сервиса той же Docker-сети
// (одно слово без точек) или host.docker.internal (заглушка Teyca в compose.dev.yaml): трафик не выходит
// с хоста. Пусто — не задан.
func checkURL(v string) error {
	if v == "" {
		return nil
	}
	u, err := url.Parse(v)
	if err != nil || u.Host == "" || u.User != nil {
		return errors.New("must be an absolute URL without credentials")
	}
	if u.Scheme == "https" {
		return nil
	}
	h := u.Hostname()
	ip := net.ParseIP(h)
	local := h == "localhost" || h == "host.docker.internal" || ip != nil && ip.IsLoopback() || ip == nil && !strings.Contains(h, ".")
	if u.Scheme != "http" || !local {
		return errors.New("must be https:// (http:// only for loopback or a Docker service name)")
	}
	return nil
}

// DatabaseURL — единственная настройка migrate: HTTP и старая БД ему не нужны.
func DatabaseURL() (string, error) {
	u, err := dsn("DATABASE_URL")
	if err == nil && u == "" {
		err = errors.New("DATABASE_URL is required")
	}
	return u, err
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
	// Только каноничный путь: ServeMux отвергает «//», «.» и «..» паникой при регистрации.
	if v == "/" || path.Clean(v) != v || strings.ContainsAny(v, "{} \t?#%") {
		return "", errors.New("WEBHOOK: path must be canonical, without {}, spaces, ?, #, %")
	}
	return v, nil
}

// env — значение или def; пустая строка — как не задано: compose передаёт незаданные переменные как ${VAR:-}.
func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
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
	return false, errors.New("invalid bool")
}
