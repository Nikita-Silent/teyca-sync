package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// healthcheck: 200 на /live — успех, иначе и без ответа — ошибка (Docker перезапустит контейнер).
func TestHealthcheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/live" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(status)
	}))
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	if err := run([]string{"healthcheck"}, ":"+port); err != nil {
		t.Fatal(err)
	}
	status = http.StatusServiceUnavailable
	if err := run([]string{"healthcheck"}, ":"+port); err == nil {
		t.Fatal("503 accepted")
	}
	srv.Close()
	if err := run([]string{"healthcheck"}, ":"+port); err == nil {
		t.Fatal("no server accepted")
	}
}

// Флаги takeover и rollback-export проверяются до обращения к БД.
func TestHandoverArgs(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "export.jsonl")
	if err := os.WriteFile(good, []byte(`{"key":"merge:2","reason":"merge_old_db","user_id":2,"state":"sending"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ta, err := parseTakeover([]string{"--not-sent", "consent:1, merge:2", "--import", good, "--apply"})
	if err != nil || !ta.apply || len(ta.notSent) != 2 || !ta.notSent["merge:2"] || len(ta.imported) != 1 {
		t.Fatalf("takeover = %+v, %v", ta, err)
	}
	for _, bad := range [][]string{{"--bogus"}, {"extra"}, {"--import", filepath.Join(dir, "missing")}} {
		if _, err := parseTakeover(bad); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
	if _, err := parseExport(nil); err == nil {
		t.Fatal("rollback-export without --out accepted")
	}
	// Существующая выгрузка не затирается.
	if err := (&exportArgs{out: good}).run(t.Context(), nil); err == nil {
		t.Fatal("existing export overwritten")
	}
}
