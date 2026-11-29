package engine

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"trimtab.io/trimtab/pkg/config"
	"trimtab.io/trimtab/pkg/inventory/prometheus"
	"trimtab.io/trimtab/pkg/state"
	"trimtab.io/trimtab/pkg/usage/querylog"
)

func buildScaleFixture(t testing.TB, dir string) (*prometheus.InventorySnapshot, []config.QueryLogSourceConfig, time.Time) {
	t.Helper()
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	old := now.Add(-45 * 24 * time.Hour)

	const numFamilies = 5000
	inv := &prometheus.InventorySnapshot{
		MetricNames:    make([]string, 0, numFamilies),
		SeriesCounts:   make(map[string]int, numFamilies),
		FirstSeenHints: make(map[string]time.Time, numFamilies),
	}
	for i := 0; i < numFamilies; i++ {
		name := fmt.Sprintf("scale_metric_%04d", i)
		inv.MetricNames = append(inv.MetricNames, name)
		// 4,500 live families @ 220 series + 500 unused families @ 20 series = 1,000,000 active series.
		if i < 4500 {
			inv.SeriesCounts[name] = 220
		} else {
			inv.SeriesCounts[name] = 20
		}
		inv.FirstSeenHints[name] = old
	}

	histPath := filepath.Join(dir, "01-history.jsonl")
	activePath := filepath.Join(dir, "02-active.jsonl")

	writeLines := func(path string, count int, startDayOffset int, spreadDays int) {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		bw := bufio.NewWriterSize(f, 256*1024)
		for i := 0; i < count; i++ {
			day := startDayOffset + (i % spreadDays)
			ts := now.Add(-time.Duration(day)*24*time.Hour - time.Duration(i%3600)*time.Second).UTC().Format(time.RFC3339)
			famIdx := i % 4500
			switch i % 19 {
			case 0:
				fmt.Fprintf(bw, `{"params":{"query":"scale_metric_%04d"},"ruleGroup":{"file":"rules.yaml","name":"rec"},"ts":"%s"}`+"\n", famIdx, ts)
			case 1:
				fmt.Fprintf(bw, `{"params":{"query":"scale_metric_%04d"},"httpRequest":{"clientIP":"10.0.0.2","headers":{"User-Agent":"trimtab/v0.1.0"}},"ts":"%s"}`+"\n", famIdx, ts)
			default:
				fmt.Fprintf(bw, `{"params":{"query":"sum by (job) (rate(scale_metric_%04d[5m]))"},"httpRequest":{"clientIP":"10.0.0.1","headers":{"User-Agent":"Grafana/12"}},"ts":"%s"}`+"\n", famIdx, ts)
			}
		}
		if err := bw.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// 95,000 lines across days 2..29 in historical file + 5,000 lines in active file (today) = 100,000 lines.
	writeLines(histPath, 95000, 2, 28)
	writeLines(activePath, 5000, 0, 2)

	sources := []config.QueryLogSourceConfig{{
		Glob:          filepath.Join(dir, "*.jsonl"),
		CursorOverlap: config.Duration(15 * time.Minute),
	}}
	return inv, sources, now
}

func TestScale_5kFamilies100kQueryLogEntries(t *testing.T) {
	dir := t.TempDir()
	inv, sources, now := buildScaleFixture(t, dir)

	cfg := config.DefaultConfig()
	cfg.Inventory.FixturePath = "scale.json"
	cfg.Inventory.EnableCollapseQueries = new(false)
	cfg.Usage.QueryLogs = sources

	ledger := state.NewLedger()
	ql1, err := querylog.ReadSourcesWithOptions(context.Background(), querylog.ReadOptions{
		Sources: sources,
		Window:  cfg.Policy.MinObservationWindow.Duration(),
		Now:     now,
		Cursors: ledger.QueryLogCursors,
	})
	if err != nil {
		t.Fatalf("cold scale querylog scan failed: %v", err)
	}
	if ql1.TotalEntries != 100000 {
		t.Fatalf("TotalEntries = %d, want 100000", ql1.TotalEntries)
	}
	// Streaming dedup keeps in-memory entries bounded well below 100k.
	if len(ql1.Entries) >= 100000 {
		t.Fatalf("expected streaming dedup to compress 100k entries, got %d", len(ql1.Entries))
	}

	rep1, err := Analyze(context.Background(), AnalyzeInput{
		Config:       cfg,
		Ledger:       ledger,
		Inventory:    inv,
		QueryLog:     ql1,
		Capabilities: alloyCaps(),
		Now:          now,
	})
	if err != nil {
		t.Fatalf("scale Analyze failed: %v", err)
	}
	if rep1.Summary.TotalFamilies != 5000 || rep1.Summary.TotalActiveSeries != 1000000 {
		t.Fatalf("unexpected scale totals: %+v", rep1.Summary)
	}
	if rep1.Summary.DroppableFamilies != 500 || rep1.Summary.DroppableSeries != 10000 {
		t.Fatalf("expected 500 droppable families (10k series), got %d/%d", rep1.Summary.DroppableFamilies, rep1.Summary.DroppableSeries)
	}

	// Incremental delta scan skips the untouched 95k-line historical file.
	run2Now := now.Add(2 * time.Hour)
	activePath := filepath.Join(dir, "02-active.jsonl")
	af, err := os.OpenFile(activePath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		fmt.Fprintf(af, `{"params":{"query":"sum by (job) (rate(scale_metric_%04d[5m]))"},"httpRequest":{"clientIP":"10.0.0.1","headers":{"User-Agent":"Grafana/12"}},"ts":"%s"}`+"\n",
			i%4500, run2Now.Add(-time.Duration(i%60)*time.Minute).UTC().Format(time.RFC3339))
	}
	if err := af.Close(); err != nil {
		t.Fatal(err)
	}

	ql2, err := querylog.ReadSourcesWithOptions(context.Background(), querylog.ReadOptions{
		Sources: sources,
		Window:  cfg.Policy.MinObservationWindow.Duration(),
		Now:     run2Now,
		Cursors: ledger.QueryLogCursors,
	})
	if err != nil {
		t.Fatalf("delta scale querylog scan failed: %v", err)
	}
	if ql2.FilesSkipped < 1 {
		t.Fatalf("expected historical 95k-line file to be skipped on delta scan, got FilesSkipped=%d", ql2.FilesSkipped)
	}
}

func BenchmarkAnalyze5kFamilies100kQueries(b *testing.B) {
	dir := b.TempDir()
	inv, sources, now := buildScaleFixture(b, dir)

	cfg := config.DefaultConfig()
	cfg.Inventory.FixturePath = "scale.json"
	cfg.Inventory.EnableCollapseQueries = new(false)
	cfg.Usage.QueryLogs = sources

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ledger := state.NewLedger()
		ql, err := querylog.ReadSourcesWithOptions(context.Background(), querylog.ReadOptions{
			Sources: sources,
			Window:  cfg.Policy.MinObservationWindow.Duration(),
			Now:     now,
		})
		if err != nil {
			b.Fatal(err)
		}
		if _, err := Analyze(context.Background(), AnalyzeInput{
			Config:       cfg,
			Ledger:       ledger,
			Inventory:    inv,
			QueryLog:     ql,
			Capabilities: alloyCaps(),
			Now:          now,
		}); err != nil {
			b.Fatal(err)
		}
	}
}
