// Package httpapi — HTTP-эндпоинты сервиса.
package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/inbox"
)

// Options — настройки приёма webhook (спека §1.1).
type Options struct {
	Webhook      string
	AuthToken    string // пустой — 503 на любой webhook (config не пускает такой запуск)
	MaxBodyBytes int64
	// Ping — проверка БД для /ready.
	Ping func(context.Context) error
	// Health — проверка для /health (журнал бонусов на разборе, возраст очереди outbox); nil — как Ping.
	// Данные попадают в ответ и при ошибке.
	Health func(context.Context) (map[string]any, error)
	// Insert пишет событие в webhook_inbox; false — такой source_event_id уже есть.
	Insert func(ctx context.Context, sourceEventID, eventType string, payload []byte, traceID string) (bool, error)
}

// Лимиты публичного порта: maxInflight — webhook, читающих тело одновременно (память: по MaxBodyBytes
// на каждый); inflightWait — сколько запрос ждёт места, затем 503; maxEventID — длина X-Event-Id и X-Trace-Id
// (колонки source_event_id и trace_id в inbox и outbox — varchar(64)).
const (
	maxInflight  = 32
	inflightWait = 5 * time.Second
	maxEventID   = 64
)

// healthTTL — сколько служебные проверки отдают прошлый результат: опрос любой частоты делает не больше
// одной проверки за окно, и /health с /ready вместе держат не больше двух соединений пула.
const healthTTL = 5 * time.Second

func live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Handler — публичный порт: только POST webhook и дешёвый /live (без БД).
func Handler(o Options) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /live", live)
	mux.HandleFunc("GET "+o.Webhook+"/live", live) // Webhook нормализован в config: "/x" без слэша в конце
	sem := make(chan struct{}, maxInflight)
	mux.HandleFunc("POST "+o.Webhook, func(w http.ResponseWriter, r *http.Request) {
		if !o.authorize(w, r) {
			return
		}
		t := time.NewTimer(inflightWait)
		defer t.Stop()
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-t.C:
			slog.Warn("webhook_too_many_inflight")
			fail(w, http.StatusServiceUnavailable, "Busy")
			return
		}
		o.webhook(w, r)
	})
	return mux
}

// Service — служебный порт (/live, /ready, /health): не публикуется наружу, см. README.
func Service(o Options) http.Handler {
	mux := http.NewServeMux()
	ping := func(ctx context.Context) (map[string]any, error) { return nil, o.Ping(ctx) }
	health := o.Health
	if health == nil {
		health = ping
	}
	mux.HandleFunc("GET /live", live)
	mux.HandleFunc("GET /ready", cached(ping))
	mux.HandleFunc("GET /health", cached(health))
	return mux
}

// cached отдаёт результат f не старше healthTTL; проверки идут по одной, ждущие получают свежий результат.
func cached(f func(context.Context) (map[string]any, error)) http.HandlerFunc {
	var mu sync.Mutex
	var at time.Time
	var status int
	var body []byte
	return func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if time.Since(at) >= healthTTL {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 2*time.Second)
			data, err := f(ctx)
			cancel()
			if data == nil {
				data = map[string]any{}
			}
			data["status"], status = "ok", http.StatusOK
			if err != nil {
				slog.Error("health_check_failed", "error", diag.String(err))
				data["status"], status = "error", http.StatusServiceUnavailable
			}
			body, _ = json.Marshal(data)
			body = append(body, '\n') // общий срез дальше только читается
			at = time.Now()
		}
		st, b := status, body
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(st)
		_, _ = w.Write(b)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]string{"detail": detail})
}

// authorize — app/api/auth.py: префикс «Bearer » необязателен; 401 / 403 / 503.
func (o Options) authorize(w http.ResponseWriter, r *http.Request) bool {
	if o.AuthToken == "" {
		fail(w, http.StatusServiceUnavailable, "Webhook auth not configured")
		return false
	}
	raw := strings.TrimSpace(r.Header.Get("Authorization"))
	if raw == "" {
		fail(w, http.StatusUnauthorized, "Missing Authorization")
		return false
	}
	token := raw
	if strings.HasPrefix(strings.ToLower(raw), "bearer ") {
		token = strings.TrimSpace(strings.TrimPrefix(raw, "Bearer ")) // как removeprefix: регистр важен
	}
	if subtle.ConstantTimeCompare([]byte(token), []byte(o.AuthToken)) != 1 {
		fail(w, http.StatusForbidden, "Invalid Authorization")
		return false
	}
	return true
}

func (o Options) webhook(w http.ResponseWriter, r *http.Request) {
	if len(r.Header.Get("X-Event-Id")) > maxEventID || len(r.Header.Get("X-Trace-Id")) > maxEventID {
		fail(w, http.StatusBadRequest, "X-Event-Id or X-Trace-Id too long")
		return
	}
	traceID := headerOrRandom(r, "X-Trace-Id")
	sourceEventID := headerOrRandom(r, "X-Event-Id")
	log := slog.With("trace_id", logID(traceID), "source_event_id", logID(sourceEventID))
	if cl, err := strconv.ParseInt(r.Header.Get("Content-Length"), 10, 64); err == nil && cl > o.MaxBodyBytes {
		log.Warn("webhook_body_too_large", "content_length", cl)
		fail(w, http.StatusRequestEntityTooLarge, "Payload too large")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, o.MaxBodyBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		log.Warn("webhook_body_too_large", "limit", o.MaxBodyBytes)
		fail(w, http.StatusRequestEntityTooLarge, "Payload too large")
		return
	}
	if errors.Is(err, os.ErrDeadlineExceeded) { // тело не дочитано за ReadTimeout сервера: ошибка, чтобы Teyca повторила
		log.Warn("webhook_body_read_timeout")
		fail(w, http.StatusRequestTimeout, "Request body timeout")
		return
	}
	if err != nil { // клиент оборвал соединение
		log.Debug("webhook_client_disconnected", "error", diag.String(err))
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
		return
	}
	if !json.Valid(body) {
		log.Warn("webhook_invalid_json")
		fail(w, http.StatusBadRequest, "Invalid JSON body")
		return
	}
	var msg map[string]json.RawMessage
	env, err := inbox.Envelope{}, json.Unmarshal(body, &msg)
	if err == nil {
		env, err = inbox.ParseEnvelope(msg)
	}
	if err != nil {
		log.Error("webhook_validation_failed", "error", diag.String(err))
		fail(w, http.StatusUnprocessableEntity, "Invalid webhook payload")
		return
	}
	// Тело сохраняется как есть, плюс три поля (webhook.py:163-189).
	msg["trace_id"], _ = json.Marshal(traceID)
	msg["source_event_id"], _ = json.Marshal(sourceEventID)
	msg["received_at"], _ = json.Marshal(time.Now().UTC().Format("2006-01-02T15:04:05.000000-07:00"))
	payload, err := json.Marshal(msg)
	if err != nil {
		fail(w, http.StatusInternalServerError, "Internal error")
		return
	}
	log.Info("webhook_received", "type", env.Type, "user_id", env.UserID)
	// Тело принято целиком: обрыв соединения клиентом не должен отменить запись (Teyca повтор не гарантирует).
	ictx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Second)
	defer cancel()
	inserted, err := o.Insert(ictx, sourceEventID, env.Type, payload, traceID)
	if err != nil {
		log.Error("webhook_inbox_insert_failed", "error", diag.String(err))
		fail(w, http.StatusInternalServerError, "Internal error")
		return
	}
	if !inserted {
		log.Info("webhook_duplicate_event")
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// logKey — ключ отпечатков внешних ID на время жизни процесса: без него телефон в X-Event-Id
// восстанавливался бы перебором по хэшу.
var logKey = func() []byte {
	k := make([]byte, 32)
	_, _ = rand.Read(k)
	return k
}()

// logID — внешний ID для логов. Заголовок задаёт клиент, и в нём могут быть персональные данные,
// поэтому в лог идёт UUID как есть (его выдаём и мы), а прочее — только отпечаток HMAC.
// В inbox и для дедупликации значение хранится как есть, как в Python.
func logID(s string) string {
	if len(s) == 36 {
		if _, err := uuid.Parse(s); err == nil {
			return s
		}
	}
	m := hmac.New(sha256.New, logKey)
	m.Write([]byte(s))
	return "h:" + hex.EncodeToString(m.Sum(nil)[:8])
}

func headerOrRandom(r *http.Request, name string) string {
	if v := strings.TrimSpace(r.Header.Get(name)); v != "" {
		return v
	}
	return uuid.NewV4().String() // как str(uuid4()) в Python
}
