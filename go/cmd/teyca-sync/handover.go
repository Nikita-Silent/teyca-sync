package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/handover"
)

// healthcheck — GET /live своего serve; код выхода — для HEALTHCHECK Docker.
func healthcheck(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return diag.Safef("healthcheck: bad address")
	}
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get("http://127.0.0.1:" + port + "/live")
	if err != nil {
		return diag.Safef("healthcheck: no answer")
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return diag.Safef("healthcheck: status %d", resp.StatusCode)
	}
	return nil
}

type takeoverArgs struct {
	notSent  map[string]bool
	imported []handover.Record
	apply    bool
}

// parseTakeover: --not-sent consent:12,merge:15 — кандидаты с полным доказательством «запроса не было»;
// --import FILE — выгрузка rollback-export при возврате после отката; --apply — записать.
func parseTakeover(args []string) (*takeoverArgs, error) {
	fs := flag.NewFlagSet("takeover", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	notSent := fs.String("not-sent", "", "")
	imp := fs.String("import", "", "")
	t := &takeoverArgs{notSent: map[string]bool{}}
	fs.BoolVar(&t.apply, "apply", false, "")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 {
		return nil, diag.Safef("takeover: bad arguments")
	}
	for _, id := range strings.Split(*notSent, ",") {
		if id = strings.TrimSpace(id); id != "" {
			t.notSent[id] = true
		}
	}
	if *imp != "" {
		f, err := os.Open(*imp)
		if err != nil {
			return nil, diag.Safef("takeover: cannot open --import file")
		}
		defer func() { _ = f.Close() }()
		if t.imported, err = handover.ReadExport(f); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (t *takeoverArgs) run(ctx context.Context, pool *pgxpool.Pool) error {
	r, err := handover.Takeover(ctx, pool, t.notSent, t.imported, t.apply)
	if err != nil {
		return err
	}
	for _, c := range r.Candidates {
		amount := ""
		if c.Amount != nil {
			amount = *c.Amount
		}
		slog.Info("takeover_candidate", "kind", c.Kind, "user_id", c.UserID, "amount", amount, "not_sent", t.notSent[c.ID()])
	}
	slog.Info("takeover_plan", "apply", t.apply, "candidates", len(r.Candidates), "needs_review", r.NeedsReview,
		"pending", r.Pending, "imported", len(t.imported), "reimported", r.Reimported, "restored_after_python_delete", r.Restored)
	if r.Restored > 0 { // Python DELETE удалил строки на разборе — они восстановлены из выгрузки
		slog.Warn("takeover_restored_deleted_records", "count", r.Restored)
	}
	return nil
}

type exportArgs struct{ out string }

func parseExport(args []string) (*exportArgs, error) {
	fs := flag.NewFlagSet("rollback-export", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	e := &exportArgs{}
	fs.StringVar(&e.out, "out", "", "")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || e.out == "" {
		return nil, diag.Safef("rollback-export: --out FILE is required")
	}
	return e, nil
}

// run пишет файл целиком или не пишет: O_EXCL — старую выгрузку не затираем.
func (e *exportArgs) run(ctx context.Context, pool *pgxpool.Pool) error {
	f, err := os.OpenFile(e.out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return diag.Safef("rollback-export: cannot create --out file (exists?)")
	}
	n, err := handover.Export(ctx, pool, f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	slog.Info("rollback_export_done", "records", n)
	return nil
}
