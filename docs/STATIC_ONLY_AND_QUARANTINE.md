# Pure-SaaS Static-Only Mode & Shadow Quarantine Workflow (`P2.6b`)

Trimtab keeps **Human-in-the-Loop / Report-Only** (`policy.allowStaticOnlyDrops: false`) and hard-drop synthesis (`synthesizer.actionMode: "drop"`) as strict defaults. This guide documents two opt-in capabilities for environments that either cannot export runtime PromQL query logs or want a reversible staging period before permanently dropping series:

1. **Pure-SaaS Opt-In Static-Only Mode (`policy.allowStaticOnlyDrops: true`)** — enables tranche activation and rule synthesis without a runtime query log, gated on full 5-category static discovery and elevated guardrails.
2. **Shadow / Quarantine Workflow (`synthesizer.actionMode: "quarantine"`)** — routes drop candidates to a cheap local short-retention sink (such as local Prometheus or VictoriaMetrics) instead of immediately discarding them, so you can soak and verify before promoting to `"drop"`.

> [!NOTE]
> Both features can be used independently or together. Using `actionMode: "quarantine"` alongside `allowStaticOnlyDrops: true` gives SaaS-only users a "no-regret" validation buffer because no runtime query log is available to power automated Regret Detection.

---

## 1. Pure-SaaS Opt-In Static-Only Mode

### Why the default stays `false`
Static scanners alone cannot observe ad-hoc Grafana Explore queries, `curl`/Python scripts hitting Prometheus `/api/v1/query`, or external SaaS UI integrations. By default (`policy.allowStaticOnlyDrops: false`), missing or incomplete runtime query-log coverage forces `ReportOnly: true` with `0` active drops.

### Gate Requirements (Fail-Closed)
Setting `policy.allowStaticOnlyDrops: true` unlocks tranche activation **only** when **all** of the following hold simultaneously:

1. **0 Hard Fetch Errors** across inventory and every configured usage scanner.
2. **0 Baseline Drift Trips** across configured static sources (sudden `>= 20%` drops in dashboards, rules, SLOs, Alertmanager matchers, or K8s consumers still block synthesis).
3. **Complete 5-Category Static Discovery Coverage:** Every category in `ValidStaticOnlyCategories()` must be actively scanned **or** explicitly attested as unused in `policy.staticOnlyAcknowledgeUnused`:
   - `dashboards`: `usage.grafana` (`url` or `dashboardsDir`) **or** `usage.perses` (`url` or `dashboardsDir`)
   - `rules`: `usage.promRules` **or** `usage.rulers`
   - `k8s_consumers`: `usage.k8sConsumers.globs` *(future `P2.6` `inCluster: true` will also satisfy this category)*
   - `alertmanager`: `usage.alertmanager` (`configPaths` or `url`)
   - `slo`: `usage.slo.globs`

If any unattested category is missing, Trimtab fails closed into `ReportOnly: true`, emits `0` drops, and populates `safety.staticOnlyMissingCategories` in the report.

### Elevated Guardrails
Even when the 5-category gate passes:
- **Hard 5.0% Tranche Cap:** `policy.staticOnlyMaxDropPercentPerTranche` defaults to `5.0` and is strictly validated in `[0, 5.0]` regardless of `policy.maxDropPercentPerTranche`. Families exceeding 5% of cluster series are excluded into `oversizedFamilies`.
- **Mandatory Human Activation:** `trimtab analyze` never activates tranches; you must explicitly approve via `trimtab synth --activate` *(and once `P2.5` GitOps PR automation is added, via human-merged PRs)*.
- **No Automated Regret Detection:** Because no runtime query log is ingested, `confidence` is pinned to **`MEDIUM`** (never `HIGH`) and automated post-drop query-log Regret Detection is inactive.
- **Prominent Warning Banners & Metrics:** Every report format (`table`, `markdown`, `json`, `html`) renders an explicit `NO RUNTIME QUERY LOG — STATIC-ONLY OPT-IN` warning banner, and `trimtab report --format prom` / `/metrics` exports `trimtab_static_only_mode 1`.
- **Unchanged Protections:** `policy.neverDrop`, `policy.minObservationWindow` family age gating, wildcard/exclude rules, and capability checks remain enforced.

### Example `trimtab.yaml` (Static-Only Opt-In)

```yaml
inventory:
  prometheusURL: http://prometheus.monitoring.svc:9090

usage:
  # 1. Dashboards (Grafana and/or Perses)
  grafana:
    url: http://grafana.monitoring.svc:3000
    bearerTokenEnv: GRAFANA_TOKEN
  # 2. Recording & Alerting Rules
  promRules:
    - /etc/prometheus/rules/*.yaml
  # 3. K8s Consumers (KEDA, Prometheus Adapter, Argo Rollouts, Flagger)
  k8sConsumers:
    globs:
      - /etc/trimtab/k8s/*.yaml
  # 4. Alertmanager Routes / Inhibitors / Silences
  alertmanager:
    configPaths:
      - /etc/alertmanager/alertmanager.yaml
  # 5. SLO Specs (Sloth / Pyrra / OpenSLO)
  slo:
    globs:
      - /etc/trimtab/slos/*.yaml

policy:
  minObservationWindow: 720h # 30d family age still enforced
  soakWindow: 168h           # 7d manual soak between tranches
  neverDrop:
    - "^up$"
    - "^scrape_.*$"
  allowStaticOnlyDrops: true
  staticOnlyMaxDropPercentPerTranche: 5.0
  # Only list categories genuinely absent from your environment:
  # staticOnlyAcknowledgeUnused:
  #   - perses
  #   - slo
```

### Example Helm `values.yaml` Snippet

```yaml
policy:
  allowStaticOnlyDrops: true
  staticOnlyMaxDropPercentPerTranche: 5.0 # schema maximum: 5
  staticOnlyAcknowledgeUnused:
    - slo
```

---

## 2. Shadow / Quarantine Workflow (`actionMode: "quarantine"`)

With `synthesizer.actionMode: "quarantine"` (default `"drop"`), Trimtab still prevents candidate metrics from reaching your expensive primary TSDB or SaaS backend, **while simultaneously routing those candidate series to a secondary cheap/local short-retention sink** using `keep` rules.

### 2.1 Grafana Alloy Target (`synthesizer.target: "alloy"`)

When `actionMode: "quarantine"`, the synthesized Alloy `declare "drop_unused"` module adds an optional `quarantine_forward_to` argument (defaulting to `[]` so existing callers that only pass `forward_to` keep working unchanged) and fans out through `trimtab_fanout` to:
- `prometheus.relabel "trimtab_drop"` -> `argument.forward_to.value` (primary sink, `action = "drop"`)
- `prometheus.relabel "trimtab_quarantine"` -> `argument.quarantine_forward_to.value` (quarantine sink, `action = "keep"`)

```yaml
synthesizer:
  target: alloy
  actionMode: quarantine
  outputPath: /etc/alloy/trimtab_drop.alloy
```

Wire the generated module in your root Alloy config:

```alloy
import.file "trimtab" {
  filename = "/etc/alloy/trimtab_drop.alloy"
}

trimtab.drop_unused "main" {
  forward_to            = [prometheus.remote_write.primary_saas.receiver]
  quarantine_forward_to = [prometheus.remote_write.local_quarantine.receiver]
}

prometheus.remote_write "local_quarantine" {
  endpoint {
    url = "http://quarantine-prom.monitoring.svc:9090/api/v1/write"
  }
}
```

### 2.2 Prometheus `remote_write` Target (`synthesizer.target: "promrw"`)

Behavior depends on `synthesizer.promRW.mode`:
- `relabel_configs` (default): outputs a 2-document YAML file — primary `drop` `write_relabel_configs` followed after `---` by secondary `keep` `write_relabel_configs` for your quarantine `remote_write` target.
- `remote_write`: outputs both the primary `remote_write[]` entry (`action: drop`) and the secondary quarantine `remote_write[]` entry (`name: <quarantineName>`, `url: <quarantineURL>`, `action: keep`).
- `prometheus_operator_patch`: outputs a strategic merge patch updating both primary `spec.remoteWrite[]` and adding/updating the secondary `quarantineName` / `quarantineURL` entry (`action: keep`).

Note: `synthesizer.promRW.quarantineURL` is **required** at config validation time whenever `target` is `promrw` (or `prometheus-remote-write`), `actionMode` is `"quarantine"`, and `promRW.mode` is `"remote_write"` or `"prometheus_operator_patch"`.

```yaml
synthesizer:
  target: promrw
  actionMode: quarantine
  outputPath: /etc/trimtab/promrw-quarantine.yaml
  promRW:
    mode: remote_write # or "relabel_configs" / "prometheus_operator_patch"
    remoteWriteName: prod-saas
    remoteWriteURL: https://saas.example.com/api/v1/write
    quarantineName: trimtab-quarantine
    quarantineURL: http://quarantine-vm.monitoring.svc:8428/api/v1/write
```

### 2.3 OpenTelemetry Collector Target (`synthesizer.target: "otel"`)

Because OTel Collector `--config` merges overwrite `service:` pipeline lists if touched, Trimtab **never writes a `service:` block**. Instead, in `"quarantine"` mode it emits two `filter` processors under `processors:`:
- `filter/trimtab`: drops candidate OTLP metric names (`name == "<otlpName>"`) on your **primary** pipeline.
- `filter/trimtab_quarantine` (customizable via `synthesizer.otel.quarantineFilterName`): drops **everything except** candidate OTLP metric names (`name != "<a>" and name != "<b>"`) so you can attach it to a **secondary** pipeline exporting to your cheap quarantine sink.

*(As in `"drop"` mode, Trimtab never heuristically reverse-translates Prometheus metric names to OTLP names and preserves `CapabilityAdvisories` for bucket-only or ambiguous drops.)*

```yaml
synthesizer:
  target: otel
  actionMode: quarantine
  outputPath: /etc/otel/trimtab-processors.yaml
  otel:
    quarantineFilterName: filter/trimtab_quarantine
```

Wire both processors explicitly in your own base OTel Collector config `service.pipelines`:

```yaml
# Base user config (passed alongside /etc/otel/trimtab-processors.yaml via --config):
service:
  pipelines:
    metrics/primary:
      receivers: [otlp]
      processors: [filter/trimtab, batch]
      exporters: [otlphttp/primary_saas]
    metrics/quarantine:
      receivers: [otlp]
      processors: [filter/trimtab_quarantine, batch]
      exporters: [prometheusremotewrite/local_quarantine]
```

Run the collector with both configs:
```bash
otelcol --config=/etc/otel/base-config.yaml --config=/etc/otel/trimtab-processors.yaml
```

---

## 3. Recommended Soak & Promote Lifecycle

1. **Preview candidates (no mutations):**
   ```bash
   trimtab analyze -c trimtab.yaml --format html --out /tmp/trimtab-audit.html
   ```
   Verify `STATIC-ONLY OPT-IN` / `Confidence: MEDIUM` and inspect the proposed tranche (`<= 5%`).
2. **Activate Tranche 1 into Quarantine:**
   ```bash
   trimtab synth -c trimtab.yaml --activate -o /etc/alloy/trimtab_drop.alloy
   ```
   Reload your collector. Primary SaaS stops ingesting Tranche 1 candidates immediately, while your local quarantine sink retains them for e.g. 7–14 days.
3. **Validate & Promote to Hard Drop:**
   Once your team confirms zero dashboard/alert/ad-hoc regressions after the soak period, either remove `quarantine_forward_to` / secondary pipeline or switch `synthesizer.actionMode: "drop"` and re-run `trimtab synth -c trimtab.yaml -o /etc/alloy/trimtab_drop.alloy`.
