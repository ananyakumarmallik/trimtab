package querylog

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"trimtab.io/trimtab/pkg/config"
	"trimtab.io/trimtab/pkg/metrics"
	"trimtab.io/trimtab/pkg/state"
)

func TestOriginClassificationAndGlob(t *testing.T) {
	dir := t.TempDir()
	log1 := `{"params":{"query":"rate(http_requests_total[5m])"},"httpRequest":{"clientIP":"10.0.0.1","path":"/api/v1/query_range","headers":{"User-Agent":"Grafana/11"}},"ts":"2026-10-22T00:00:00Z"}
{"params":{"query":"sum(orders_deprecated_latency_seconds_bucket)"},"ruleGroup":{"file":"rules/orders.yaml","name":"orders_legacy"},"ts":"2026-11-01T00:00:00Z"}
{"params":{"query":"count({__name__=~\".+\"})"},"httpRequest":{"clientIP":"10.0.0.9","path":"/api/v1/query","headers":{"User-Agent":"cardinality-explorer"}},"ts":"2026-11-10T00:00:00Z"}
{"params":{"query":"up"},"ts":"2026-11-21T00:00:00Z"}
`
	if err := os.WriteFile(filepath.Join(dir, "replica-0.jsonl"), []byte(log1), 0o600); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)
	res, err := ReadSources(
		context.Background(),
		[]config.QueryLogSourceConfig{{Glob: filepath.Join(dir, "*.jsonl")}},
		[]config.ExcludeSource{{Type: "query_caller", Value: "cardinality-explorer"}},
		30*24*time.Hour,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.APIUserCount != 1 {
		t.Errorf("APIUserCount = %d, want 1", res.APIUserCount)
	}
	if res.RuleEvalCount != 2 { // 1 explicit ruleGroup + 1 nil httpRequest
		t.Errorf("RuleEvalCount = %d, want 2", res.RuleEvalCount)
	}
	if res.ExcludedCount != 1 {
		t.Errorf("ExcludedCount = %d, want 1", res.ExcludedCount)
	}
	if days := res.LatestTimestamp.Sub(res.EarliestTimestamp).Hours() / 24.0; days < 29.9 {
		t.Errorf("coverage = %.2fd, want ~30d", days)
	}
	if len(res.ObservedDates) != 4 {
		t.Errorf("ObservedDates len = %d, want 4 (%+v)", len(res.ObservedDates), res.ObservedDates)
	}
	// Verify excluded entry produced no usage ref
	for _, r := range res.Refs {
		if r.Origin == metrics.OriginExcludedExplorer {
			t.Fatalf("excluded explorer query should not emit UsageRef")
		}
	}
}

func TestDashboardUIDHeaderExtractionAndExclusion(t *testing.T) {
	dir := t.TempDir()
	logContent := `{"params":{"query":"rate(kept_metric[5m])"},"httpRequest":{"clientIP":"10.0.0.1","path":"/api/v1/query_range","headers":{"User-Agent":"Grafana/11","X-Dashboard-UID":"dash-keep"}},"ts":"2026-11-20T00:00:00Z"}
{"params":{"query":"count({__name__=~\".+\"})"},"httpRequest":{"clientIP":"10.0.0.1","path":"/api/v1/query","headers":{"User-Agent":"Grafana/11","X-Dashboard-UID":"dash-exp"}},"ts":"2026-11-21T00:00:00Z"}
`
	if err := os.WriteFile(filepath.Join(dir, "q.jsonl"), []byte(logContent), 0o600); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)
	res, err := ReadSources(
		context.Background(),
		[]config.QueryLogSourceConfig{{Glob: filepath.Join(dir, "*.jsonl")}},
		[]config.ExcludeSource{{Type: "dashboard_uid", Value: "dash-exp"}},
		30*24*time.Hour,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.APIUserCount != 1 || res.ExcludedCount != 1 {
		t.Fatalf("got api=%d excluded=%d, want 1/1", res.APIUserCount, res.ExcludedCount)
	}
	if len(res.Refs) != 1 || res.Refs[0].DashboardUID != "dash-keep" || res.Refs[0].MetricName != "kept_metric" {
		t.Fatalf("unexpected refs: %+v", res.Refs)
	}
}

func TestPromAnalyticsProxyArrayFormat(t *testing.T) {
	dir := t.TempDir()
	content := `[
		{"query":"sum by (service) (payments_total)","timestamp":"2026-11-01T00:00:00Z","clientIP":"10.1.2.3"},
		{"queryParam":"rate(checkout_total[5m])","timestamp":"2026-11-21T00:00:00Z","caller":"grafana"}
	]`
	p := filepath.Join(dir, "proxy.json")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := ReadSources(context.Background(), []config.QueryLogSourceConfig{{Glob: p, Format: "prom-analytics-proxy"}}, nil, 30*24*time.Hour, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if res.APIUserCount != 2 || len(res.Refs) != 2 {
		t.Fatalf("expected 2 api-user entries & refs, got api=%d refs=%d", res.APIUserCount, len(res.Refs))
	}
}

func TestLokiQueryLogSource(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Scope-OrgID") != "prod-tenant" {
			http.Error(w, "missing tenant header", http.StatusUnauthorized)
			return
		}
		resp := map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "streams",
				"result": []any{
					map[string]any{
						"stream": map[string]string{"job": "prometheus"},
						"values": [][2]string{
							{strconv.FormatInt(t0.UnixNano(), 10), `{"params":{"query":"rate(loki_api_metric[5m])"},"httpRequest":{"clientIP":"10.0.0.1"},"ts":"2026-11-20T10:00:00Z"}`},
							{strconv.FormatInt(t1.UnixNano(), 10), `level=info caller=grafana query="sum by (service) (mimir_frontend_metric)"`},
						},
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	res, err := ReadSources(
		context.Background(),
		[]config.QueryLogSourceConfig{{
			Loki: &config.LokiQueryLogConfig{
				URL:       srv.URL,
				Query:     `{job="prometheus"}`,
				TenantID:  "prod-tenant",
				Window:    config.Duration(48 * time.Hour),
				ChunkSize: config.Duration(48 * time.Hour),
			},
		}},
		nil,
		48*time.Hour,
		t1.Add(time.Hour),
	)
	if err != nil {
		t.Fatalf("Loki ReadSources error: %v", err)
	}
	if res.APIUserCount != 2 {
		t.Fatalf("APIUserCount = %d, want 2", res.APIUserCount)
	}
	seen := map[string]bool{}
	for _, ref := range res.Refs {
		seen[ref.MetricName] = true
	}
	if !seen["loki_api_metric"] || !seen["mimir_frontend_metric"] {
		t.Fatalf("missing expected metrics from Loki: %+v", seen)
	}
}

func TestLokiPaginationParamQuerySelfExclusionAndStreamingDedup(t *testing.T) {
	t.Run("multi-page Loki pagination, param_query, and trimtab User-Agent auto-exclusion", func(t *testing.T) {
		t0 := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
		allValues := [][2]string{
			{strconv.FormatInt(t0.UnixNano(), 10), `level=info caller=grafana param_query="rate(page1_a[5m])"`},
			{strconv.FormatInt(t0.Add(time.Second).UnixNano(), 10), `level=info caller=grafana param_query="rate(page1_b[5m])"`},
			{strconv.FormatInt(t0.Add(2*time.Second).UnixNano(), 10), `level=info user_agent="trimtab/v0.1.0" param_query="count(count without (pod) (should_be_excluded))"`},
			{strconv.FormatInt(t0.Add(3*time.Second).UnixNano(), 10), `level=info caller=grafana param_match[]="{__name__=\"series_match_metric\"}"`},
			{strconv.FormatInt(t0.Add(4*time.Second).UnixNano(), 10), `level=info caller=grafana query="rate(page3_c[5m])"`},
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			startNs, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
			limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
			var page [][2]string
			for _, v := range allValues {
				tsNs, _ := strconv.ParseInt(v[0], 10, 64)
				if tsNs >= startNs {
					page = append(page, v)
					if len(page) == limit {
						break
					}
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "streams",
					"result": []any{
						map[string]any{"stream": map[string]string{"job": "mimir"}, "values": page},
					},
				},
			})
		}))
		defer srv.Close()

		res, err := ReadSources(
			context.Background(),
			[]config.QueryLogSourceConfig{{
				Loki: &config.LokiQueryLogConfig{
					URL:       srv.URL,
					Query:     `{job="mimir"}`,
					Limit:     2,
					Window:    config.Duration(24 * time.Hour),
					ChunkSize: config.Duration(24 * time.Hour),
				},
			}},
			nil,
			24*time.Hour,
			t0.Add(time.Hour),
		)
		if err != nil {
			t.Fatalf("paginated Loki ReadSources failed: %v", err)
		}
		if res.TotalEntries != 5 || res.APIUserCount != 4 || res.ExcludedCount != 1 {
			t.Fatalf("unexpected counts: total=%d api=%d excluded=%d", res.TotalEntries, res.APIUserCount, res.ExcludedCount)
		}
		seen := map[string]bool{}
		for _, ref := range res.Refs {
			seen[ref.MetricName] = true
		}
		for _, want := range []string{"page1_a", "page1_b", "series_match_metric", "page3_c"} {
			if !seen[want] {
				t.Errorf("missing paginated metric %q in %+v", want, seen)
			}
		}
		if seen["should_be_excluded"] {
			t.Fatal("trimtab/ User-Agent query must be auto-excluded and never emit UsageRef")
		}
	})

	t.Run("Loki tie-guard fails closed", func(t *testing.T) {
		t0 := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "streams",
					"result": []any{
						map[string]any{
							"stream": map[string]string{"job": "mimir"},
							"values": [][2]string{
								{strconv.FormatInt(t0.UnixNano(), 10), `level=info caller=grafana query="m1"`},
								{strconv.FormatInt(t0.UnixNano(), 10), `level=info caller=grafana query="m2"`},
							},
						},
					},
				},
			})
		}))
		defer srv.Close()

		_, err := ReadSources(
			context.Background(),
			[]config.QueryLogSourceConfig{{
				Loki: &config.LokiQueryLogConfig{
					URL:       srv.URL,
					Query:     `{job="mimir"}`,
					Limit:     2,
					Window:    config.Duration(24 * time.Hour),
					ChunkSize: config.Duration(24 * time.Hour),
				},
			}},
			nil,
			24*time.Hour,
			t0.Add(time.Hour),
		)
		if err == nil || !strings.Contains(err.Error(), "tie-guard") {
			t.Fatalf("expected tie-guard fail-closed error, got %v", err)
		}
	})

	t.Run("streaming dedup preserves HitCount and LatestTS for regret detection", func(t *testing.T) {
		dir := t.TempDir()
		lines := `{"params":{"query":"rate(dropped_m[5m])"},"httpRequest":{"clientIP":"10.0.0.1","headers":{"User-Agent":"Grafana/11"}},"ts":"2026-11-21T08:00:00Z"}
{"params":{"query":"rate(dropped_m[5m])"},"httpRequest":{"clientIP":"10.0.0.1","headers":{"User-Agent":"Grafana/11"}},"ts":"2026-11-21T10:00:00Z"}
{"params":{"query":"rate(dropped_m[5m])"},"httpRequest":{"clientIP":"10.0.0.1","headers":{"User-Agent":"Grafana/11"}},"ts":"2026-11-21T12:00:00Z"}
{"params":{"query":"rate(self_check[5m])"},"httpRequest":{"clientIP":"10.0.0.2","headers":{"User-Agent":"trimtab/v0.1.0"}},"ts":"2026-11-21T12:00:00Z"}
`
		if err := os.WriteFile(filepath.Join(dir, "q.jsonl"), []byte(lines), 0o600); err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 11, 21, 13, 0, 0, 0, time.UTC)
		res, err := ReadSources(context.Background(), []config.QueryLogSourceConfig{{Glob: filepath.Join(dir, "*.jsonl")}}, nil, 24*time.Hour, now)
		if err != nil {
			t.Fatal(err)
		}
		if res.TotalEntries != 4 || res.APIUserCount != 3 || res.ExcludedCount != 1 {
			t.Fatalf("unexpected totals: %+v", res)
		}
		if len(res.Entries) != 2 {
			t.Fatalf("expected 2 deduplicated entries (1 api-user + 1 excluded), got %d", len(res.Entries))
		}
		dedup := res.Entries[0]
		if dedup.HitCount != 3 {
			t.Errorf("HitCount = %d, want 3", dedup.HitCount)
		}
		if !dedup.EarliestTimestamp.Equal(time.Date(2026, 11, 21, 8, 0, 0, 0, time.UTC)) {
			t.Errorf("EarliestTimestamp = %v", dedup.EarliestTimestamp)
		}
		if !dedup.Timestamp.Equal(time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)) {
			t.Errorf("LatestTS = %v", dedup.Timestamp)
		}
		if len(res.Refs) != 1 || !res.Refs[0].Timestamp.Equal(time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)) {
			t.Errorf("expected single deduplicated UsageRef with LatestTS, got %+v", res.Refs)
		}
	})
}

func TestMimirRealLogfmtParsingAndExclusions(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 18, 0, 42, 0, time.UTC)
	lines := [][2]string{
		// F1: unquoted single-token param_query and param_match[]
		{strconv.FormatInt(t0.UnixNano(), 10), `ts=2026-11-25T18:00:42Z caller=handler.go:430 level=info user=e2e msg="query stats" user_agent=autoscaler/keda-standin-1.0 param_query=e2e_autoscaler_metric header_user_agent=autoscaler/keda-standin-1.0 header_x_scope_orgid=e2e status=success`},
		{strconv.FormatInt(t0.Add(time.Second).UnixNano(), 10), `ts=2026-11-25T18:00:43Z caller=handler.go:430 level=info user=e2e msg="query stats" user_agent=Grafana/12.3.1 param_query=count(e2e:rr_live:rate5m) status=success`},
		{strconv.FormatInt(t0.Add(2*time.Second).UnixNano(), 10), `ts=2026-11-25T18:00:44Z caller=handler.go:430 level=info user=e2e msg="query stats" user_agent=curl/8.11.1 param_match[]=e2e_series_probe_gauge status=success`},
		// F3a: slow query detected omits user_agent= and only logs header_user_agent=
		{strconv.FormatInt(t0.Add(3*time.Second).UnixNano(), 10), `ts=2026-11-25T18:00:45Z caller=handler.go:315 level=info user=e2e msg="slow query detected" method=GET path=/prometheus/api/v1/query time_taken=3.14ms param_query="count(count without (shard) (e2e_unused_big_gauge))" header_cache_control= header_user_agent=trimtab/v0.0.1-beta.3-e2e header_x_scope_orgid=e2e`},
		// F3b: caller=handler.go:430 must NOT shadow user_agent=explorer/... for query_caller exclusions
		{strconv.FormatInt(t0.Add(4*time.Second).UnixNano(), 10), `ts=2026-11-25T18:00:46Z caller=handler.go:430 level=info user=e2e msg="query stats" user_agent=explorer/cardinality-audit-1.0 param_query="count by (__name__) ({__name__=~\".+\"})" status=success`},
		// F3c: header_x_dashboard_uid= must be extracted and matched by dashboard_uid exclusions
		{strconv.FormatInt(t0.Add(5*time.Second).UnixNano(), 10), `ts=2026-11-25T18:00:47Z caller=handler.go:430 level=info user=e2e msg="query stats" user_agent=Grafana/12.3.1 param_query="topk(20, count by (__name__) ({__name__=~\".+\"}))" header_user_agent=Grafana/12.3.1 header_x_dashboard_uid=e2e-cardinality-explorer header_x_grafana_user=admin status=success`},
		// F3c: non-excluded Grafana query preserves DashboardUID and resolves ClientCaller to User-Agent (not handler.go:430)
		{strconv.FormatInt(t0.Add(6*time.Second).UnixNano(), 10), `ts=2026-11-25T18:00:48Z caller=handler.go:430 level=info user=e2e msg="query stats" user_agent=Grafana/12.3.1 param_query="sum by (job) (rate(e2e_used_requests_total[5m]))" header_x_dashboard_uid=e2e-overview status=success`},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "streams",
				"result": []any{
					map[string]any{"stream": map[string]string{"component": "query-frontend"}, "values": lines},
				},
			},
		})
	}))
	defer srv.Close()

	res, err := ReadSources(
		context.Background(),
		[]config.QueryLogSourceConfig{{
			Loki: &config.LokiQueryLogConfig{
				URL:       srv.URL,
				Query:     `{component="query-frontend"}`,
				Window:    config.Duration(20 * time.Minute),
				ChunkSize: config.Duration(time.Hour),
			},
		}},
		[]config.ExcludeSource{
			{Type: "query_caller", Value: "explorer"},
			{Type: "dashboard_uid", Value: "e2e-cardinality-explorer"},
		},
		20*time.Minute,
		t0.Add(time.Minute),
	)
	if err != nil {
		t.Fatalf("ReadSources failed: %v", err)
	}
	if res.RequestedWindow != 20*time.Minute {
		t.Errorf("RequestedWindow = %v, want 20m", res.RequestedWindow)
	}
	if res.TotalEntries != 7 || res.APIUserCount != 4 || res.ExcludedCount != 3 {
		t.Fatalf("unexpected counts: total=%d api=%d excluded=%d", res.TotalEntries, res.APIUserCount, res.ExcludedCount)
	}

	seen := map[string]metrics.UsageRef{}
	for _, ref := range res.Refs {
		seen[ref.MetricName] = ref
	}
	for _, want := range []string{"e2e_autoscaler_metric", "e2e:rr_live:rate5m", "e2e_series_probe_gauge", "e2e_used_requests_total"} {
		if _, ok := seen[want]; !ok {
			t.Errorf("missing expected parsed metric %q in %+v", want, seen)
		}
	}
	if _, leaked := seen["e2e_unused_big_gauge"]; leaked {
		t.Fatal("slow-query trimtab/ header_user_agent must be auto-excluded")
	}
	if ref := seen["e2e_used_requests_total"]; ref.DashboardUID != "e2e-overview" || ref.ClientCaller != "Grafana/12.3.1" {
		t.Errorf("unexpected Grafana ref metadata: dashboardUID=%q clientCaller=%q", ref.DashboardUID, ref.ClientCaller)
	}
	if ref := seen["e2e_autoscaler_metric"]; ref.ClientCaller != "autoscaler/keda-standin-1.0" {
		t.Errorf("expected ClientCaller=autoscaler/keda-standin-1.0 (not handler.go:430), got %q", ref.ClientCaller)
	}
}

func TestIncrementalQueryLogCursorsLokiAndFiles(t *testing.T) {
	t.Run("Loki cold scan -> delta scan -> config reset -> full-rescan -> fail-closed", func(t *testing.T) {
		base := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
		t1 := base.Add(47 * time.Hour)            // 2026-11-21T23:00:00Z
		run1Now := base.Add(48 * time.Hour)       // 2026-11-22T00:00:00Z
		t2 := run1Now.Add(3 * time.Hour)          // 2026-11-22T03:00:00Z
		run2Now := run1Now.Add(6 * time.Hour)     // 2026-11-22T06:00:00Z
		overlap := 15 * time.Minute

		allValues := [][2]string{
			{strconv.FormatInt(base.Add(time.Hour).UnixNano(), 10), `level=info caller=grafana param_query="rate(cold_m[5m])"`},
			{strconv.FormatInt(t1.Add(-5*time.Minute).UnixNano(), 10), `level=info caller=grafana param_query="rate(boundary_m[5m])"`},
			{strconv.FormatInt(t1.UnixNano(), 10), `level=info caller=grafana param_query="rate(t1_m[5m])"`},
			{strconv.FormatInt(t2.UnixNano(), 10), `level=info caller=grafana param_query="rate(delta_m[5m])"`},
		}

		var observedStarts []time.Time
		failNext := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failNext {
				http.Error(w, "loki outage", http.StatusInternalServerError)
				return
			}
			startNs, _ := strconv.ParseInt(r.URL.Query().Get("start"), 10, 64)
			endNs, _ := strconv.ParseInt(r.URL.Query().Get("end"), 10, 64)
			observedStarts = append(observedStarts, time.Unix(0, startNs).UTC())

			var vals [][2]string
			for _, v := range allValues {
				ns, _ := strconv.ParseInt(v[0], 10, 64)
				if ns >= startNs && ns <= endNs {
					vals = append(vals, v)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "streams",
					"result": []any{
						map[string]any{"stream": map[string]string{"job": "mimir"}, "values": vals},
					},
				},
			})
		}))
		defer srv.Close()

		src := config.QueryLogSourceConfig{
			CursorOverlap: config.Duration(overlap),
			Loki: &config.LokiQueryLogConfig{
				URL:       srv.URL,
				Query:     `{job="mimir"}`,
				Window:    config.Duration(48 * time.Hour),
				ChunkSize: config.Duration(72 * time.Hour),
			},
		}

		// 1. Cold scan
		res1, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources: []config.QueryLogSourceConfig{src},
			Window:  48 * time.Hour,
			Now:     run1Now,
		})
		if err != nil {
			t.Fatalf("cold scan failed: %v", err)
		}
		if res1.IncrementalSources != 0 || len(res1.UpdatedCursors) != 1 {
			t.Fatalf("expected 1 cursor after cold scan, inc=%d cursors=%d", res1.IncrementalSources, len(res1.UpdatedCursors))
		}
		if !observedStarts[0].Equal(run1Now.Add(-48 * time.Hour)) {
			t.Fatalf("cold scan start = %v, want %v", observedStarts[0], run1Now.Add(-48*time.Hour))
		}
		var curKey string
		for k := range res1.UpdatedCursors {
			curKey = k
		}
		if !res1.UpdatedCursors[curKey].LastScannedAt.Equal(t1) {
			t.Fatalf("LastScannedAt = %v, want %v", res1.UpdatedCursors[curKey].LastScannedAt, t1)
		}

		// 2. Delta scan: starts at t1 - 15m, includes boundary_m, t1_m, delta_m, NOT cold_m; RequestedWindow == run2Now - (t1 - 15m).
		observedStarts = nil
		res2, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources: []config.QueryLogSourceConfig{src},
			Window:  48 * time.Hour,
			Now:     run2Now,
			Cursors: res1.UpdatedCursors,
		})
		if err != nil {
			t.Fatalf("delta scan failed: %v", err)
		}
		wantStart := t1.Add(-overlap)
		if len(observedStarts) != 1 || !observedStarts[0].Equal(wantStart) {
			t.Fatalf("delta scan start = %v, want %v", observedStarts, wantStart)
		}
		if res2.IncrementalSources != 1 || res2.APIUserCount != 3 {
			t.Fatalf("unexpected delta scan metrics: inc=%d api=%d", res2.IncrementalSources, res2.APIUserCount)
		}
		if res2.RequestedWindow != run2Now.Sub(wantStart) {
			t.Fatalf("RequestedWindow = %v, want %v", res2.RequestedWindow, run2Now.Sub(wantStart))
		}
		if !res2.UpdatedCursors[curKey].LastScannedAt.Equal(t2) {
			t.Fatalf("updated LastScannedAt = %v, want %v", res2.UpdatedCursors[curKey].LastScannedAt, t2)
		}

		// 3. Changing LogQL selector resets cursor to full window with warning
		observedStarts = nil
		changedSrc := src
		changedCopy := *src.Loki
		changedCopy.Query = `{job="mimir-prod"}`
		changedSrc.Loki = &changedCopy
		resReset, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources: []config.QueryLogSourceConfig{changedSrc},
			Window:  48 * time.Hour,
			Now:     run2Now,
			Cursors: res2.UpdatedCursors,
		})
		if err != nil {
			t.Fatalf("config reset scan failed: %v", err)
		}
		if !observedStarts[0].Equal(run2Now.Add(-48*time.Hour)) || resReset.IncrementalSources != 0 {
			t.Fatalf("expected full scan after query change, start=%v inc=%d", observedStarts[0], resReset.IncrementalSources)
		}
		if len(resReset.Warnings) == 0 || !strings.Contains(resReset.Warnings[0], "resetting incremental cursor") {
			t.Fatalf("expected cursor reset warning, got %v", resReset.Warnings)
		}

		// 4. FullRescan bypasses cursor
		observedStarts = nil
		resFull, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources:    []config.QueryLogSourceConfig{src},
			Window:     48 * time.Hour,
			Now:        run2Now,
			Cursors:    res2.UpdatedCursors,
			FullRescan: true,
		})
		if err != nil {
			t.Fatalf("full rescan failed: %v", err)
		}
		if !observedStarts[0].Equal(run2Now.Add(-48*time.Hour)) || resFull.IncrementalSources != 0 {
			t.Fatalf("expected --full-rescan to query full window, start=%v inc=%d", observedStarts[0], resFull.IncrementalSources)
		}

		// 5. Hard fetch failure must not return partial UpdatedCursors
		failNext = true
		if _, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources: []config.QueryLogSourceConfig{src},
			Window:  48 * time.Hour,
			Now:     run2Now,
			Cursors: res2.UpdatedCursors,
		}); err == nil {
			t.Fatal("expected error when Loki fails")
		}
	})

	t.Run("local rotated gzip and active JSONL skip unchanged old files on delta scan", func(t *testing.T) {
		dir := t.TempDir()
		oldGZ := filepath.Join(dir, "01-old.jsonl.gz")
		activeLog := filepath.Join(dir, "02-active.jsonl")

		gzFile, err := os.Create(oldGZ)
		if err != nil {
			t.Fatal(err)
		}
		gw := gzip.NewWriter(gzFile)
		_, _ = gw.Write([]byte(`{"params":{"query":"old_rotated_m"},"httpRequest":{"clientIP":"10.0.0.1"},"ts":"2026-11-10T10:00:00Z"}` + "\n"))
		_ = gw.Close()
		_ = gzFile.Close()

		line0 := `{"params":{"query":"day20_pre_overlap_m"},"httpRequest":{"clientIP":"10.0.0.1"},"ts":"2026-11-20T09:00:00Z"}` + "\n"
		line1 := `{"params":{"query":"day20_m"},"httpRequest":{"clientIP":"10.0.0.1"},"ts":"2026-11-20T10:00:00Z"}` + "\n"
		if err := os.WriteFile(activeLog, []byte(line0+line1), 0o600); err != nil {
			t.Fatal(err)
		}

		run1Now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
		src := config.QueryLogSourceConfig{
			Glob:          filepath.Join(dir, "*"),
			CursorOverlap: config.Duration(15 * time.Minute),
		}
		res1, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources: []config.QueryLogSourceConfig{src},
			Window:  30 * 24 * time.Hour,
			Now:     run1Now,
		})
		if err != nil {
			t.Fatalf("cold file scan failed: %v", err)
		}
		if res1.FilesScanned != 2 || res1.FilesSkipped != 0 || res1.APIUserCount != 3 {
			t.Fatalf("unexpected cold file counts: scanned=%d skipped=%d api=%d", res1.FilesScanned, res1.FilesSkipped, res1.APIUserCount)
		}

		// Append new line to activeLog; 01-old.jsonl.gz stays untouched.
		// line0 (09:00) is older than scanStart (09:45) and filtered out; line1 (10:00, inside overlap) + line2 (14:00) are read.
		line2 := `{"params":{"query":"day20_new_m"},"httpRequest":{"clientIP":"10.0.0.1"},"ts":"2026-11-20T14:00:00Z"}` + "\n"
		if err := os.WriteFile(activeLog, []byte(line0+line1+line2), 0o600); err != nil {
			t.Fatal(err)
		}

		run2Now := time.Date(2026, 11, 20, 16, 0, 0, 0, time.UTC)
		res2, err := ReadSourcesWithOptions(context.Background(), ReadOptions{
			Sources: []config.QueryLogSourceConfig{src},
			Window:  30 * 24 * time.Hour,
			Now:     run2Now,
			Cursors: res1.UpdatedCursors,
		})
		if err != nil {
			t.Fatalf("delta file scan failed: %v", err)
		}
		if res2.FilesSkipped != 1 || res2.FilesScanned != 1 || res2.APIUserCount != 2 {
			t.Fatalf("expected 1 skipped gz file and 2 entries (overlap+new), got skipped=%d scanned=%d api=%d",
				res2.FilesSkipped, res2.FilesScanned, res2.APIUserCount)
		}
		gotMetrics := map[string]bool{}
		for _, r := range res2.Refs {
			gotMetrics[r.MetricName] = true
		}
		if gotMetrics["old_rotated_m"] || gotMetrics["day20_pre_overlap_m"] || !gotMetrics["day20_m"] || !gotMetrics["day20_new_m"] {
			t.Fatalf("unexpected metrics in delta scan: %+v", gotMetrics)
		}
		if wantSpan := run2Now.Sub(time.Date(2026, 11, 20, 9, 45, 0, 0, time.UTC)); res2.RequestedWindow != wantSpan {
			t.Fatalf("RequestedWindow = %v, want %v", res2.RequestedWindow, wantSpan)
		}

		// Verify cursor state survives JSON round-trip.
		var cur *state.QueryLogCursor
		for _, c := range res2.UpdatedCursors {
			cur = c
		}
		if cur == nil || !cur.LastScannedAt.Equal(time.Date(2026, 11, 20, 14, 0, 0, 0, time.UTC)) {
			t.Fatalf("unexpected updated file cursor: %+v", cur)
		}
	})
}
