package handover

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Пульс Python worker: нет каталога, он пуст или свежий только app.json (Python app) — не ждём; свежий файл
// задачи — ждём и отказываем по сроку; устаревший — идём дальше; устарел во время ожидания — тоже.
func TestWaitPythonStopped(t *testing.T) {
	pythonWait, pythonPoll = 200*time.Millisecond, 20*time.Millisecond
	ctx := context.Background()
	dir := t.TempDir()
	if err := waitPythonStopped(ctx, filepath.Join(dir, "none")); err != nil {
		t.Fatalf("missing dir: %v", err)
	}
	if err := waitPythonStopped(ctx, dir); err != nil {
		t.Fatalf("empty dir (new volume): %v", err)
	}
	write := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(`{}`), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	write("app.json")
	if err := waitPythonStopped(ctx, dir); err != nil {
		t.Fatalf("python app only: %v", err)
	}
	consumers := write("consumers.json")
	if err := waitPythonStopped(ctx, dir); err == nil || !strings.Contains(err.Error(), "still running") {
		t.Fatalf("fresh worker heartbeat: %v", err)
	}
	old := time.Now().Add(-2 * pythonFresh)
	if err := os.Chtimes(consumers, old, old); err != nil {
		t.Fatal(err)
	}
	if err := waitPythonStopped(ctx, dir); err != nil {
		t.Fatalf("stale worker heartbeat: %v", err)
	}
	if err := os.Chtimes(consumers, time.Now(), time.Now()); err != nil {
		t.Fatal(err)
	}
	pythonWait = 5 * time.Second
	time.AfterFunc(100*time.Millisecond, func() { _ = os.Chtimes(consumers, old, old) })
	if err := waitPythonStopped(ctx, dir); err != nil {
		t.Fatalf("stopped while waiting: %v", err)
	}
}
