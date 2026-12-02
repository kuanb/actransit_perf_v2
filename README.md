# actransit_perf_v2

Minutely AC Transit GTFS-Realtime vehicle scraper running on Google Cloud.
Migrated from val.town as a learning project for Go and GCP.

## What it does

Every minute, Cloud Scheduler pings a Cloud Run service (`/scrape`).
The service fetches the AC Transit GTFS-Realtime vehicle feed, decodes
the protobuf, and writes two JSON objects to a GCS bucket:

- `latest.json` — vehicle entities from the most recent fetch
- `history.json` — last 10 snapshots of `latest.json`

A second job (`/refresh-stops`) runs every 6 hours, deriving the unique
route IDs from `latest.json` and fetching the stops list for each route
from AC Transit's `/allstops` endpoint, written to a third object:

- `route_stops.json` — `[{routeName, processedStops}]` for each active route

Another minutely job (`/scrape-ridership`) fetches AC Transit's realtime APC
attributes into an independent, append-only BigQuery table. It also publishes a
small live snapshot with a rolling 24-hour series for the public ridership page:

- `ridership/latest.json` — current vehicles, crowding fields, transparent rider estimates, and one systemwide summary per minute for the last 24 hours

Both minutely upstream requests also write one health observation to BigQuery,
including latency, HTTP status, response size, and a categorized failure outcome
for timeouts, 4xx/5xx responses, transport errors, and invalid payloads. Raw
request rows expire after 90 days; permanent hourly and daily summaries are
generated with each daily report. Every 15 minutes, `/generate-api-health`
publishes a current seven-day health window that treats any scheduled minute
without a usable response as unavailable and records the longest consecutive
outage per feed.

A third job (`/refresh-gtfs`) runs nightly at 22:00 America/Los_Angeles,
downloads the static GTFS zip, hashes it, and writes a new dated archive
plus updates `gtfs/current.zip` only if the hash changed:

- `gtfs/current.zip` — the most recent GTFS, also tagged with the SHA-256 in metadata
- `gtfs/<YYYYMMDDTHHMMSSZ>.zip` — immutable dated archives of each version observed

The performance tracker writes completed trips to BigQuery. Daily, weekly,
and monthly generators combine those observations with the GTFS schedule and
publish report JSON under `stats/`. The agency-comparison fields reproduce AC
Transit's Service Operated and On-Time Performance definitions from independent
data, including route-level weekday/weekend time-of-day breakdowns. A daily
`/refresh-published-kpis` job imports AC Transit's published monthly values for
side-by-side comparison.

The daily generator also publishes a small school-service report for El Cerrito
High and Korematsu Middle. It compares every expected morning trip with a 250 m
school-arrival geofence, preserves the effective-dated school start time used
for that day, and reports confirmed origin departures more than 15 minutes late.
Reports are limited to weekdays within each school's effective-dated academic
calendar and exclude district holidays, recesses, and secondary no-school days.

The report card and route pages also link to an experimental read-only analysis
interface. A public Cloud Run agent uses Vertex AI to prefer purpose-built
private MCP tools, then fall back to a structured warehouse query when those
methods do not cover an otherwise answerable question. The fallback exposes the
allowlisted table schema and accepts table, columns, typed filters, approved
aggregates, grouping, ordering, and visualization instructions. It never accepts
SQL, expressions, joins, arbitrary object names, or write operations. Every
warehouse query has a mandatory completed-service-date partition, a 31-day and
200-row cap, parameterized values, a 512 MiB billing limit, and the
MCP service account's read-only IAM.
Responses carry structured text, maps, charts, tables, data sources, and the exact
timeframe used. Route deep dives can return Mapbox maps with bounded GeoJSON for
the current route patterns, every scheduled stop, stop-level delay, and focused
stop-to-stop slowdown and catch-up sections. Distance-profile charts place those
sections along the representative route pattern. The private MCP builds the SQL aggregates,
geometry, and styling; the model selects a typed tool and summarizes its result.
The browser keeps the numbered question chain and follow-up composer
inside the analysis panel while preserving every answer and its structured
maps, charts, tables, warnings, and sources for the active thread. Answer prose
supports safe bold, italic, underline, code, list formatting, and the common
`\rightarrow` arrow notation emitted by analysis models.
Route service-profile answers include absolute scheduled and Dropped / not
observed trip bars plus a 24-hour by 7-day heatmap keyed to scheduled trip starts.
Exploratory results can also request bounded line, bar, pie, heatmap, or point-map
artifacts while always retaining the underlying result table.

Route comparisons are segmented by service type. Open-ended rankings default
to regular Local/Rapid/Tempo service; 600-series Supplementary School Service,
800-series All Nighter service, and lettered Transbay routes are ranked only
within their own groups. The MCP rejects cross-group comparisons and includes
the service type and official AC Transit classification source in structured
results. Multi-period route questions use a dedicated trend ranking that keeps
highest totals separate from first-to-last change, returns every daily or
seven-day period value, and uses an explicit zero-baseline policy.

## Design docs

In-progress / planned services have architecture artifacts under `docs/`:

- [`docs/architecture.md`](docs/architecture.md) — vehicle performance tracking service (planned)
- [`docs/data-model.md`](docs/data-model.md) — state, processed GTFS, and BigQuery schemas (planned)

## Public endpoints

The cache bucket is world-readable so frontends can fetch the JSON
directly via HTTPS, with permissive CORS for browsers:

| Resource         | URL                                                                                       |
|------------------|-------------------------------------------------------------------------------------------|
| Latest vehicles  | `https://storage.googleapis.com/transit-203605-actransit-cache/latest.json`               |
| Vehicle history  | `https://storage.googleapis.com/transit-203605-actransit-cache/history.json`              |
| Route stops      | `https://storage.googleapis.com/transit-203605-actransit-cache/route_stops.json`          |
| Live ridership   | `https://storage.googleapis.com/transit-203605-actransit-cache/ridership/latest.json`     |
| Current GTFS     | `https://storage.googleapis.com/transit-203605-actransit-cache/gtfs/current.zip`          |
| Latest daily report | `https://storage.googleapis.com/transit-203605-actransit-cache/stats/latest.json`       |
| Latest weekly report | `https://storage.googleapis.com/transit-203605-actransit-cache/stats/weekly/latest.json` |
| Current API health | `https://storage.googleapis.com/transit-203605-actransit-cache/stats/api-health/latest.json` |
| Latest monthly KPI report | `https://storage.googleapis.com/transit-203605-actransit-cache/stats/monthly/latest.json` |
| Published AC Transit KPIs | `https://storage.googleapis.com/transit-203605-actransit-cache/stats/published-kpis/latest.json` |
| Latest school report | `https://storage.googleapis.com/transit-203605-actransit-cache/stats/schools/latest.json` |
| Analysis UI config | `https://storage.googleapis.com/transit-203605-actransit-cache/analysis/config.json` |
| Public analysis conversations | `https://storage.googleapis.com/transit-203605-actransit-cache/analysis/public-chats/` |

## Stack

- **Compute:** Cloud Run (Go 1.25 scraper; Python 3.13 analysis agent and MCP)
- **Schedule:** Cloud Scheduler → HTTPS + OIDC
- **Cache:** Cloud Storage (GCS)
- **Analysis:** Vertex AI Gemini + FastMCP + Firestore rate limits
- **Analysis archives:** private eval records plus redacted public conversation JSON, both partitioned by UTC date/hour
- **Warehouse:** BigQuery with partition pruning and per-query byte caps
- **Secrets:** Secret Manager (`actransit-token`, `actransit-gtfs-token`, `actransit-ridership-token`)
- **Alerts:** Cloud Monitoring → email
- **IaC:** Terraform (state in GCS)

## Scraper monitoring

The [Cloud Monitoring dashboard](https://console.cloud.google.com/monitoring/dashboards/custom/ee810a0e-ef1b-433e-923b-b9cceac8e4c4?project=transit-203605)
shows scraper alerts, KPI snapshot age, request errors, and pipeline metrics.
Turn on **Show closed alerts** in the Scraper alerts widget to see which
incidents recovered in the selected time range.

Scraper emails link to the dashboard and report 10 minutes without a
successful vehicle or ridership scrape, or a missing published KPI snapshot
or one older than 48 hours. The 15-minute API health job checks when the
published KPI snapshot was last written. Individual scraper 5xx responses are
visible on the dashboard.

The public [Data pipeline status](https://ac-transit.com/status/) page reads
`stats/status/latest.json` from the cache bucket. The existing API health job
checks publication times for vehicle, ridership, and KPI snapshots every
15 minutes and retains the 20 most recent recoveries it detects.

## Deploy

One-time prerequisites: `gcloud auth login`, `gcloud auth application-default login`,
required APIs enabled, and a Terraform state bucket at
`gs://transit-203605-tfstate`.

```sh
make tf-init                # only the first time
make release                # build + deploy at HEAD's git SHA (use this for code changes)
make deploy                 # terraform apply at the currently-running tag (infra-only changes)
make tf-plan TAG=<sha>      # preview the exact image tag and analysis kill-switch state
make build                  # just build (rare; use release instead)
make invoke                 # curl /scrape with your identity token
make logs                   # recent Cloud Run logs
make analysis-logs          # recent analysis-agent and MCP logs
make analysis-chat-logs DATE=YYYY-MM-DD HOUR=HH  # private archived chats for one UTC hour
make analysis-query-logs    # structured-query usage and bounded query specs (30 days)
make backfill-agency-kpis-history  # rebuild KPI comparison history after deployment
make backfill-school-stats-history # build school reports for every indexed service date
```

`make deploy` refuses to run if the tag isn't in Artifact Registry, so you
can't accidentally deploy a tag whose build hasn't finished pushing.

The deploy targets preserve the live Cloud Run value of `ANALYSIS_ENABLED` by
default, so a normal release neither disables the public interface nor defeats
an active kill switch. Use `make deploy ANALYSIS_ENABLED=false` to disable it or
`make deploy ANALYSIS_ENABLED=true` to re-enable it. If the analysis service
does not exist yet, deploy defaults it to `false`, matching Terraform's safe
default for a new environment.

Terraform confirmation remains interactive by default. For an authorized
non-interactive deploy, first inspect `make tf-plan TAG=<sha>`, then run
`make deploy TAG=<sha> AUTO_APPROVE=1`. If `make release` finishes all three
Cloud Builds but fails or loses its terminal during Terraform apply, do not
rebuild: rerun that deploy command with the SHA printed by the release.

### Versioning

Image tags are auto-derived from the current git short SHA (e.g.
`abc1234`). Every commit ships under a unique tag — no semver, no
manual bumping, no chance of re-tagging an old SHA and Cloud Run silently
keeping the prior digest. If the working tree is dirty, the tag is
suffixed `-dirty` and `make release` prompts before building it.

| Change                                  | Command           |
|-----------------------------------------|-------------------|
| Go code (`cmd/`, future `internal/`)    | `make release`    |
| Analysis code (`services/`)             | `make release`    |
| `Dockerfile` or `go.mod` / `go.sum`     | `make release`    |
| Terraform only (`infra/*.tf`)           | `make deploy`     |

`make deploy` queries Cloud Run for the currently-running image and
applies Terraform against that tag, so it physically can't downgrade or
default to `v1`. Override either default with `TAG=` (e.g.
`make release TAG=hotfix1` for a friendly name).

### Finding the current version

```sh
# What's actually deployed right now:
gcloud run services describe actransit-scraper --region us-west1 \
  --format='value(spec.template.spec.containers[].image)'

# All tags in Artifact Registry (newest last):
gcloud artifacts docker tags list \
  us-west1-docker.pkg.dev/transit-203605/actransit-scraper/scraper
```

### Rollback

Old tags stay in Artifact Registry. Roll back by deploying a prior tag:

```sh
make deploy TAG=<prior-sha>
```

Cloud Run will roll a new revision pointing at the old image. The faster
console-only path (no Terraform involved) is `gcloud run services
update-traffic actransit-scraper --region us-west1 --to-revisions=<rev>=100` —
flips traffic to a previously deployed revision instantly, but Terraform state
will then disagree until you reconcile.

## Testing

Run `make test` to execute Go and analysis-policy unit tests locally (no GCP
credentials or network calls).
The optional live model regression suites use normal rate-limited questions and
are intentionally not part of CI:

```sh
make eval-analysis-route-groups ANALYSIS_API_URL=https://actransit-analysis-agent-komsnvluna-uw.a.run.app
make eval-analysis-conversations ANALYSIS_API_URL=https://actransit-analysis-agent-komsnvluna-uw.a.run.app
make eval-analysis-conversations ANALYSIS_API_URL=https://actransit-analysis-agent-komsnvluna-uw.a.run.app EVAL_CASE=route_51a_default_window_schedule_change_regression
make analysis-eval-logs
```

The service logs only prompt feature tags, bounded tool arguments, and policy
outcomes—not raw visitor prompts. Every structured-query fallback also logs its
validated table, fields, filters, grouping, ordering, visualization, row count,
bytes processed, and outcome. `make analysis-query-logs FRESHNESS=90d` exposes
those events for finding recurring patterns worth promoting into purpose-built
tools. The checked-in synthetic cases preserve the
exact category-sensitive and multi-turn chart-contract phrasings used to detect
model/tool-selection drift. Raw records remain in the private eval archive.
Successful turns submitted after public history was enabled also produce a
minimal redacted object in the public cache. The static `/ask/history/` page
lists and reads those objects directly from GCS without a history API. Earlier
private-only conversations are not copied into the public archive.
After a deploy, `make smoke` verifies the live service end-to-end via curl
and `gsutil`. A pre-commit hook is available — install with
`make hooks-install` to auto-run `go vet` + `go test` before every commit.
GitHub Actions runs the same checks on every push to `main`. See
[`docs/testing.md`](docs/testing.md) for what each tier covers and what's
intentionally not unit-tested.

## Cost

The existing collection and reporting path is designed for roughly $1–2/month.
For light public-analysis use, expect approximately another **$0.50–$3.50/month**:
Cloud Run, Firestore, and BigQuery should remain in their free tiers, while
Gemini 3.5 Flash-Lite tokens are the main incremental cost. This assumes roughly
10–30 questions/day at about 2,000–6,000 input tokens and 300–700 output tokens
per question across the tool-calling turns. The configured shared cap of 60
accepted questions/day bounds a busier month to roughly **$3–$7**, depending on
tool-result size. These are planning estimates, not a billing guarantee.

The public defaults are one question every 20 seconds per browser, at most two
active questions, 10 accepted questions per browser/day, 60 accepted questions
globally/day, three clarifying follow-ups after an initial answer, four tool
calls/question, 500 prompt characters, and 100 MiB maximum BigQuery bytes billed
per query. Follow-ups retain only the bounded prior question, narrative answer,
and timeframe for one hour; every turn consumes the normal cooldown and daily
allowances. All are Terraform variables except the tool-call and response-size
caps, which are service environment settings.
The raw Terraform default leaves the public kill switch off for a new
environment; the production Make targets preserve the live state. Activate the
interface in a new environment only after the private MCP and route-scoped
browser flow pass smoke checks.
