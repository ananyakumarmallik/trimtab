package querylog

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"trimtab.io/trimtab/pkg/config"
	"trimtab.io/trimtab/pkg/state"
)

// DefaultCursorOverlap is the safety overlap re-scanned before LastScannedAt on
// incremental query-log runs so boundary queries never miss Regret or usage.
const DefaultCursorOverlap = 15 * time.Minute

// ReadOptions configures query-log ingestion with optional persisted incremental cursors (P2.4).
type ReadOptions struct {
	Sources    []config.QueryLogSourceConfig
	Excludes   []config.ExcludeSource
	Window     time.Duration
	Now        time.Time
	Cursors    map[string]*state.QueryLogCursor
	FullRescan bool
}

func lokiSourceKey(idx int, cfg *config.LokiQueryLogConfig) string {
	return fmt.Sprintf("loki:%d:%s", idx, strings.TrimRight(strings.TrimSpace(cfg.URL), "/"))
}

func lokiFingerprint(cfg *config.LokiQueryLogConfig, effectiveWindow time.Duration) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		"loki",
		strings.TrimRight(strings.TrimSpace(cfg.URL), "/"),
		strings.TrimSpace(cfg.TenantID),
		strings.TrimSpace(cfg.Query),
		effectiveWindow.String(),
	}, "\x00")))
	return hex.EncodeToString(sum[:])
}

func fileSourceKey(idx int, src config.QueryLogSourceConfig) string {
	return fmt.Sprintf("file:%d:%s", idx, strings.TrimSpace(src.Glob))
}

func fileFingerprint(src config.QueryLogSourceConfig) string {
	format := strings.TrimSpace(src.Format)
	if format == "" {
		format = "auto"
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{
		"file",
		strings.TrimSpace(src.Glob),
		format,
	}, "\x00")))
	return hex.EncodeToString(sum[:])
}

func effectiveCursorOverlap(configured, window time.Duration) time.Duration {
	if configured > 0 {
		if window > 0 && configured > window {
			return window
		}
		return configured
	}
	overlap := DefaultCursorOverlap
	if window > 0 && window < time.Hour {
		overlap = window / 4
		if window >= 4*time.Minute && overlap < time.Minute {
			overlap = time.Minute
		}
	}
	return overlap
}

func resolveIncrementalWindow(
	prev *state.QueryLogCursor,
	fingerprint string,
	fullStart, end time.Time,
	overlap time.Duration,
	fullRescan, disableIncremental bool,
) (scanStart time.Time, incremental bool, resetReason string) {
	if fullRescan || disableIncremental || prev == nil || prev.LastScannedAt.IsZero() {
		return fullStart, false, ""
	}
	if prev.Fingerprint != fingerprint {
		return fullStart, false, "source configuration changed"
	}
	if !end.IsZero() && prev.LastScannedAt.After(end) {
		return fullStart, false, "clock moved backward relative to cursor"
	}
	candidate := prev.LastScannedAt.Add(-overlap)
	if !fullStart.IsZero() && candidate.Before(fullStart) {
		candidate = fullStart
	}
	return candidate, true, ""
}
