package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"cloud.google.com/go/civil"
	monitoring "cloud.google.com/go/monitoring/apiv3/v2"
	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"cloud.google.com/go/storage"
	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	maxHistory          = 10
	latestObjectKey     = "latest.json"
	historyObjectKey    = "history.json"
	routeStopsObjectKey = "route_stops.json"
	gtfsCurrentKey      = "gtfs/current.zip"
	gtfsHashMetaKey     = "feed-hash"
	feedURLTemplate     = "https://api.actransit.org/transit/gtfsrt/vehicles?token=%s"
	allStopsURLTemplate = "https://api.actransit.org/transit/actrealtime/allstops?rt=%s&token=%s"
	gtfsURLTemplate     = "https://api.actransit.org/transit/gtfs/download?token=%s"
)

var (
	gcsClient  *storage.Client
	bucketName string

	apiToken       *tokenCache
	gtfsToken      *tokenCache
	ridershipToken *tokenCache
)

type tokenCache struct {
	name  string
	once  sync.Once
	value string
	err   error
}

func (t *tokenCache) Get(ctx context.Context) (string, error) {
	t.once.Do(func() {
		c, err := secretmanager.NewClient(ctx)
		if err != nil {
			t.err = err
			return
		}
		defer c.Close()
		resp, err := c.AccessSecretVersion(ctx, &secretmanagerpb.AccessSecretVersionRequest{Name: t.name})
		if err != nil {
			t.err = fmt.Errorf("access %s: %w", t.name, err)
			return
		}
		t.value = string(resp.Payload.Data)
	})
	return t.value, t.err
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	bucketName = os.Getenv("CACHE_BUCKET")
	apiSecretName := os.Getenv("SECRET_NAME")
	gtfsSecretName := os.Getenv("GTFS_SECRET_NAME")
	ridershipSecretName := os.Getenv("RIDERSHIP_SECRET_NAME")
	projectID = os.Getenv("PROJECT_ID")
	if bucketName == "" || apiSecretName == "" || gtfsSecretName == "" || ridershipSecretName == "" || projectID == "" {
		slog.Error("missing required env",
			"CACHE_BUCKET", bucketName,
			"SECRET_NAME", apiSecretName,
			"GTFS_SECRET_NAME", gtfsSecretName,
			"RIDERSHIP_SECRET_NAME", ridershipSecretName,
			"PROJECT_ID", projectID,
		)
		os.Exit(1)
	}
	apiToken = &tokenCache{name: apiSecretName}
	gtfsToken = &tokenCache{name: gtfsSecretName}
	ridershipToken = &tokenCache{name: ridershipSecretName}

	ctx := context.Background()
	c, err := storage.NewClient(ctx)
	if err != nil {
		slog.Error("storage.NewClient failed", "err", err)
		os.Exit(1)
	}
	defer c.Close()
	gcsClient = c

	mc, err := monitoring.NewMetricClient(ctx)
	if err != nil {
		slog.Error("monitoring.NewMetricClient failed", "err", err)
		os.Exit(1)
	}
	defer mc.Close()
	metricsClient = mc

	bq, err := bigquery.NewClient(ctx, projectID)
	if err != nil {
		slog.Error("bigquery.NewClient failed", "err", err)
		os.Exit(1)
	}
	defer bq.Close()
	bqClient = bq

	bqWrite, err := managedwriter.NewClient(ctx, projectID)
	if err != nil {
		slog.Error("managedwriter.NewClient failed", "err", err)
		os.Exit(1)
	}
	defer bqWrite.Close()
	apiRequestBQWriter, err = newBQStorageWriter(ctx, bqWrite, apiRequestBQTable, apiRequestObservation{})
	if err != nil {
		slog.Error("initialize api request writer failed", "err", err)
		os.Exit(1)
	}
	defer apiRequestBQWriter.Close()
	ridershipBQWriter, err = newBQStorageWriter(ctx, bqWrite, ridershipBQTable, ridershipObservationRow{})
	if err != nil {
		slog.Error("initialize ridership writer failed", "err", err)
		os.Exit(1)
	}
	defer ridershipBQWriter.Close()

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	http.HandleFunc("/scrape", handleScrape)
	http.HandleFunc("/scrape-ridership", handleScrapeRidership)
	http.HandleFunc("/refresh-stops", handleRefreshStops)
	http.HandleFunc("/refresh-gtfs", handleRefreshGTFS)
	http.HandleFunc("/track-performance", handleTrackPerformance)
	http.HandleFunc("/generate-api-health", handleGenerateAPIHealth)
	http.HandleFunc("/generate-daily-stats", handleGenerateDailyStats)
	http.HandleFunc("/generate-school-stats", handleGenerateSchoolStats)
	http.HandleFunc("/generate-daily-agency-kpis", handleGenerateDailyAgencyKPIs)
	http.HandleFunc("/generate-weekly-stats", handleGenerateWeeklyStats)
	http.HandleFunc("/generate-monthly-stats", handleGenerateMonthlyStats)
	http.HandleFunc("/refresh-published-kpis", handleRefreshPublishedKPIs)
	http.HandleFunc("/backfill-day", handleBackfillDay)
	http.HandleFunc("/backfill-bunching", handleBackfillBunching)
	http.HandleFunc("/backfill-agency-kpis", handleBackfillAgencyKPIs)
	http.HandleFunc("/", handleHealth)

	slog.Info("listening", "port", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		slog.Error("server failed", "err", err)
		os.Exit(1)
	}
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "ok")
}

func handleScrape(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if err := scrape(r.Context()); err != nil {
		slog.Error("scrape failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("scrape ok", "duration_ms", time.Since(start).Milliseconds())
	fmt.Fprintln(w, "ok")
}

func handleRefreshStops(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	stats, err := refreshStops(r.Context())
	if err != nil {
		slog.Error("refresh-stops failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("refresh-stops ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"routes_total", stats.Total,
		"routes_failed", stats.Failed,
	)
	fmt.Fprintln(w, "ok")
}

func handleTrackPerformance(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	stats, err := trackPerformance(r.Context())
	if err != nil {
		slog.Error("track-performance failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if stats.Conflict {
		slog.Info("track-performance conflict",
			"duration_ms", time.Since(start).Milliseconds(),
			"note", "another writer updated state.json first; will reconcile next minute",
		)
	} else {
		slog.Info("track-performance ok",
			"duration_ms", time.Since(start).Milliseconds(),
			"in_flight", stats.InFlight,
			"new_trips", stats.NewTripsStarted,
			"trips_expired", stats.TripsExpired,
			"trips_completed", stats.TripsCompleted,
			"probes_appended", stats.ProbesAppended,
			"departures_detected", stats.DeparturesDetected,
			"arrivals_detected", stats.StopArrivalsDetected,
			"trips_missing_shape", stats.TripsMissingShape,
			"bq_rows_observations", stats.RowsWrittenObs,
			"bq_rows_probes", stats.RowsWrittenProbes,
			"in_flight_after_read", stats.InFlightAfterRead,
			"in_flight_after_update", stats.InFlightAfterUpdate,
			"in_flight_after_prune", stats.InFlightAfterPrune,
			"stuck_trips", stats.StuckTrips,
			"read_gen", stats.ReadGen,
			"write_gen", stats.WriteGen,
		)
	}
	fmt.Fprintln(w, "ok")
}

func handleGenerateDailyStats(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	dateStr := r.URL.Query().Get("service_date")
	var sd civil.Date
	if dateStr != "" {
		parsed, err := civil.ParseDate(dateStr)
		if err != nil {
			http.Error(w, "invalid service_date: "+err.Error(), http.StatusBadRequest)
			return
		}
		sd = parsed
	} else {
		sd = defaultStatsServiceDate(time.Now())
	}
	stats, err := generateDailyStats(r.Context(), sd)
	if err != nil {
		slog.Error("generate-daily-stats failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("generate-daily-stats ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"service_date", sd.String(),
		"routes", len(stats.Routes),
		"system_total_trips", stats.System.TotalTrips,
		"scheduled_trips", stats.ScheduleCompliance.ScheduledTrips,
		"ran_trips", stats.ScheduleCompliance.RanTrips,
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleGenerateSchoolStats(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	dateStr := r.URL.Query().Get("service_date")
	var serviceDate civil.Date
	if dateStr != "" {
		parsed, err := civil.ParseDate(dateStr)
		if err != nil {
			http.Error(w, "invalid service_date: "+err.Error(), http.StatusBadRequest)
			return
		}
		serviceDate = parsed
	} else {
		serviceDate = defaultStatsServiceDate(time.Now())
	}
	stats, err := generateSchoolStatsForDate(r.Context(), serviceDate)
	if err != nil {
		slog.Error("generate-school-stats failed", "service_date", serviceDate.String(), "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("generate-school-stats ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"service_date", serviceDate.String(),
		"schools", len(stats.Schools),
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleGenerateDailyAgencyKPIs(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	dateStr := r.URL.Query().Get("service_date")
	var serviceDate civil.Date
	if dateStr != "" {
		parsed, err := civil.ParseDate(dateStr)
		if err != nil {
			http.Error(w, "invalid service_date: "+err.Error(), http.StatusBadRequest)
			return
		}
		serviceDate = parsed
	} else {
		serviceDate = previousPTDate(time.Now())
	}
	updated, err := regenerateDailyAgencyKPI(r.Context(), serviceDate)
	if err != nil {
		slog.Error("generate-daily-agency-kpis failed", "service_date", serviceDate, "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !updated {
		http.Error(w, "daily stats not found for "+serviceDate.String(), http.StatusNotFound)
		return
	}
	slog.Info("generate-daily-agency-kpis ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"service_date", serviceDate,
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"service_date": serviceDate.String(), "status": "updated"})
}

func handleBackfillDay(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	dateStr := r.URL.Query().Get("service_date")
	if dateStr == "" {
		http.Error(w, "service_date query parameter is required (YYYY-MM-DD)", http.StatusBadRequest)
		return
	}
	sd, err := civil.ParseDate(dateStr)
	if err != nil {
		http.Error(w, "invalid service_date: "+err.Error(), http.StatusBadRequest)
		return
	}
	force := r.URL.Query().Get("force") == "true"

	stats, err := processBackfillDay(r.Context(), sd, force)
	if err != nil {
		slog.Error("backfill-day failed", "service_date", sd.String(), "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("backfill-day ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"service_date", sd.String(),
		"csvs_listed", stats.CSVsListed,
		"csvs_read", stats.CSVsRead,
		"rows_kept", stats.RowsKept,
		"trips", stats.TripsReconstructed,
		"vehicles", stats.VehiclesObserved,
		"obs_inserted", stats.ObsRowsInserted,
		"probes_inserted", stats.ProbeRowsInserted,
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleBackfillBunching(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	startDate, err := civil.ParseDate(r.URL.Query().Get("start_date"))
	if err != nil {
		http.Error(w, "invalid start_date: "+err.Error(), http.StatusBadRequest)
		return
	}
	endDate, err := civil.ParseDate(r.URL.Query().Get("end_date"))
	if err != nil {
		http.Error(w, "invalid end_date: "+err.Error(), http.StatusBadRequest)
		return
	}
	result, err := processBunchingBackfill(r.Context(), startDate, endDate, r.URL.Query().Get("force") == "true")
	if err != nil {
		slog.Error("backfill-bunching failed", "start_date", startDate.String(), "end_date", endDate.String(), "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("backfill-bunching ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"start_date", result.StartDate,
		"end_date", result.EndDate,
		"daily_updated", result.DailyUpdated,
		"daily_skipped", result.DailySkipped,
		"daily_missing", result.DailyMissing,
		"weekly_updated", result.WeeklyUpdated,
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

func handleGenerateWeeklyStats(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	weekEndStr := r.URL.Query().Get("week_end")
	var weekEnd civil.Date
	if weekEndStr != "" {
		parsed, err := civil.ParseDate(weekEndStr)
		if err != nil {
			http.Error(w, "invalid week_end: "+err.Error(), http.StatusBadRequest)
			return
		}
		weekEnd = parsed
	} else {
		weekEnd = defaultWeekEndSaturday(time.Now())
	}
	stats, err := processWeeklyStats(r.Context(), weekEnd)
	if err != nil {
		slog.Error("generate-weekly-stats failed", "week_end", weekEnd.String(), "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("generate-weekly-stats ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"week_start", stats.WeekStart,
		"week_end", stats.WeekEnd,
		"routes", len(stats.RouteDailyServiceDelivered),
		"route_hourly_routes", len(stats.RouteDelayByHour),
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleGenerateAPIHealth(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	metricCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	if err := emitPublishedKPILastPublication(metricCtx); err != nil {
		slog.Error("measure published KPI snapshot freshness failed", "err", err)
	}
	cancel()

	stats, err := generateCurrentAPIHealth(r.Context(), start)
	if err != nil {
		slog.Error("generate-api-health failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("generate-api-health ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"period_start", stats.PeriodStart,
		"period_end", stats.PeriodEnd,
		"sources", len(stats.Sources),
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleGenerateMonthlyStats(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	monthStr := r.URL.Query().Get("month")
	var month civil.Date
	if monthStr != "" {
		parsed, err := parseMonth(monthStr)
		if err != nil {
			http.Error(w, "invalid month: "+err.Error(), http.StatusBadRequest)
			return
		}
		month = parsed
	} else {
		month = defaultMonthlyStatsMonth(time.Now())
	}
	stats, err := generateMonthlyStats(r.Context(), month)
	if err != nil {
		slog.Error("generate-monthly-stats failed", "month", monthStr, "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("generate-monthly-stats ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"month", stats.Month,
		"status", stats.Status,
		"days_available", stats.DaysAvailable,
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleRefreshPublishedKPIs(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	stats, err := refreshPublishedKPIs(r.Context())
	if err != nil {
		slog.Error("refresh-published-kpis failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	slog.Info("refresh-published-kpis ok",
		"duration_ms", time.Since(start).Milliseconds(),
		"service_operated_months", len(stats.ServiceOperated),
		"on_time_performance_months", len(stats.OnTimePerformance),
	)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(stats)
}

func handleRefreshGTFS(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	force := r.URL.Query().Get("force") == "true"
	stats, err := refreshGTFS(r.Context(), force)
	if err != nil {
		slog.Error("refresh-gtfs failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if stats.Changed {
		slog.Info("refresh-gtfs updated",
			"duration_ms", time.Since(start).Milliseconds(),
			"bytes", stats.Bytes,
			"new_hash", stats.NewHash[:12],
			"archive_key", stats.ArchiveKey,
			"routes_processed", stats.RoutesProcessed,
		)
	} else {
		slog.Info("refresh-gtfs unchanged",
			"duration_ms", time.Since(start).Milliseconds(),
			"bytes", stats.Bytes,
			"hash", stats.NewHash[:12],
		)
	}
	fmt.Fprintln(w, "ok")
}

func scrape(ctx context.Context) error {
	token, err := apiToken.Get(ctx)
	if err != nil {
		return fmt.Errorf("get token: %w", err)
	}

	body, observation, err := fetchObservedAPI(ctx, acTransitHTTPClient, apiSourceVehicleLocations, fmt.Sprintf(feedURLTemplate, token))
	defer func() { recordAPIRequest(ctx, observation) }()
	if err != nil {
		return fmt.Errorf("fetch feed: %w", err)
	}

	feed := &gtfs.FeedMessage{}
	if err := proto.Unmarshal(body, feed); err != nil {
		setAPIRequestFailure(&observation, "decode_error", err)
		return fmt.Errorf("decode protobuf: %w", err)
	}

	vehiclesJSON, err := entitiesToJSON(feed.Entity)
	if err != nil {
		return fmt.Errorf("marshal entities: %w", err)
	}

	prevLatest, _, err := readObject(ctx, latestObjectKey)
	if err != nil {
		return fmt.Errorf("read previous latest: %w", err)
	}

	if err := writeObject(ctx, latestObjectKey, vehiclesJSON); err != nil {
		return fmt.Errorf("write latest: %w", err)
	}

	if err := updateHistory(ctx, prevLatest); err != nil {
		return fmt.Errorf("update history: %w", err)
	}

	return nil
}

type refreshStats struct {
	Total  int
	Failed int
}

type routeStopsEntry struct {
	RouteName      string          `json:"routeName"`
	ProcessedStops json.RawMessage `json:"processedStops"`
}

func refreshStops(ctx context.Context) (refreshStats, error) {
	var stats refreshStats

	token, err := apiToken.Get(ctx)
	if err != nil {
		return stats, fmt.Errorf("get token: %w", err)
	}

	latestBytes, exists, err := readObject(ctx, latestObjectKey)
	if err != nil {
		return stats, fmt.Errorf("read latest: %w", err)
	}
	if !exists {
		return stats, errors.New("latest.json not yet written; run /scrape first")
	}

	var rawEntities []json.RawMessage
	if err := json.Unmarshal(latestBytes, &rawEntities); err != nil {
		return stats, fmt.Errorf("parse latest: %w", err)
	}

	routeSet := make(map[string]struct{})
	um := protojson.UnmarshalOptions{DiscardUnknown: true}
	for _, raw := range rawEntities {
		e := &gtfs.FeedEntity{}
		if err := um.Unmarshal(raw, e); err != nil {
			continue
		}
		v := e.GetVehicle()
		if v == nil {
			continue
		}
		t := v.GetTrip()
		if t == nil {
			continue
		}
		if rid := t.GetRouteId(); rid != "" {
			routeSet[rid] = struct{}{}
		}
	}

	out := make([]routeStopsEntry, 0, len(routeSet))
	for routeName := range routeSet {
		stats.Total++
		url := fmt.Sprintf(allStopsURLTemplate, routeName, token)
		body, err := httpGet(ctx, url)
		if err != nil {
			slog.Warn("allstops fetch failed", "route", routeName, "err", err)
			stats.Failed++
			out = append(out, routeStopsEntry{RouteName: routeName, ProcessedStops: json.RawMessage("null")})
			continue
		}
		out = append(out, routeStopsEntry{RouteName: routeName, ProcessedStops: body})
	}

	payload, err := json.Marshal(out)
	if err != nil {
		return stats, err
	}
	if err := writeObject(ctx, routeStopsObjectKey, payload); err != nil {
		return stats, fmt.Errorf("write route_stops: %w", err)
	}
	return stats, nil
}

type gtfsStats struct {
	Bytes           int
	PrevHash        string
	NewHash         string
	Changed         bool
	ArchiveKey      string
	RoutesProcessed int
}

func refreshGTFS(ctx context.Context, force bool) (gtfsStats, error) {
	var stats gtfsStats

	token, err := gtfsToken.Get(ctx)
	if err != nil {
		return stats, fmt.Errorf("get gtfs token: %w", err)
	}

	body, err := httpGet(ctx, fmt.Sprintf(gtfsURLTemplate, token))
	if err != nil {
		return stats, fmt.Errorf("download gtfs: %w", err)
	}
	stats.Bytes = len(body)

	sum := sha256.Sum256(body)
	stats.NewHash = hex.EncodeToString(sum[:])

	attrs, err := gcsClient.Bucket(bucketName).Object(gtfsCurrentKey).Attrs(ctx)
	switch {
	case err == nil:
		stats.PrevHash = attrs.Metadata[gtfsHashMetaKey]
		// force=true bypasses the hash short-circuit. Useful when a prior
		// refresh succeeded at the GTFS level but failed mid-write of the
		// per-route processed JSONs (e.g. OOM), leaving an incomplete cache
		// on GCS that this code path would otherwise consider up-to-date.
		if !force && stats.PrevHash == stats.NewHash {
			return stats, nil
		}
	case errors.Is(err, storage.ErrObjectNotExist):
		// first run: nothing to compare
	default:
		return stats, fmt.Errorf("get current attrs: %w", err)
	}

	stats.Changed = true
	stats.ArchiveKey = fmt.Sprintf("gtfs/%s.zip", time.Now().UTC().Format("20060102T150405Z"))

	routes, err := processGTFS(body, stats.NewHash)
	if err != nil {
		return stats, fmt.Errorf("process gtfs: %w", err)
	}
	stats.RoutesProcessed = len(routes)

	if err := writeGTFSObject(ctx, stats.ArchiveKey, body, stats.NewHash); err != nil {
		return stats, fmt.Errorf("write archive: %w", err)
	}
	if err := writeGTFSObject(ctx, gtfsCurrentKey, body, stats.NewHash); err != nil {
		return stats, fmt.Errorf("write current: %w", err)
	}
	if err := writePerRouteJSONs(ctx, routes); err != nil {
		return stats, fmt.Errorf("write per-route: %w", err)
	}
	return stats, nil
}

func writeGTFSObject(ctx context.Context, key string, data []byte, hash string) error {
	w := gcsClient.Bucket(bucketName).Object(key).NewWriter(ctx)
	w.ContentType = "application/zip"
	w.Metadata = map[string]string{gtfsHashMetaKey: hash}
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

func httpGet(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, sanitizeHTTPError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("upstream %s: %s", req.URL.Path, resp.Status)
	}
	return io.ReadAll(resp.Body)
}

func entitiesToJSON(entities []*gtfs.FeedEntity) ([]byte, error) {
	m := protojson.MarshalOptions{UseProtoNames: false, EmitUnpopulated: false}
	out := make([]json.RawMessage, 0, len(entities))
	for _, e := range entities {
		j, err := m.Marshal(e)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return json.Marshal(out)
}

func updateHistory(ctx context.Context, newest []byte) error {
	if newest == nil {
		return nil
	}
	historyBytes, exists, err := readObject(ctx, historyObjectKey)
	if err != nil {
		return err
	}
	var history []json.RawMessage
	if exists {
		if err := json.Unmarshal(historyBytes, &history); err != nil {
			return fmt.Errorf("parse history: %w", err)
		}
	}
	history = append([]json.RawMessage{newest}, history...)
	if len(history) > maxHistory {
		history = history[:maxHistory]
	}
	out, err := json.Marshal(history)
	if err != nil {
		return err
	}
	return writeObject(ctx, historyObjectKey, out)
}

func writeObject(ctx context.Context, key string, data []byte) error {
	w := gcsClient.Bucket(bucketName).Object(key).NewWriter(ctx)
	w.ContentType = "application/json"
	// GCS defaults to Cache-Control: public, max-age=3600 on publicly-readable
	// objects, which made latest.json serve stale via the public URL despite
	// per-minute writes. We need every fetch to revalidate.
	w.CacheControl = "no-cache, max-age=0"
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

func readObject(ctx context.Context, key string) ([]byte, bool, error) {
	r, err := gcsClient.Bucket(bucketName).Object(key).NewReader(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer r.Close()
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		return nil, false, err
	}
	return buf.Bytes(), true, nil
}
