package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"cloud.google.com/go/storage"
)

const (
	pipelineStatusKey           = "stats/status/latest.json"
	pipelineStatusRecoveryLimit = 20
)

type pipelineStatusSnapshot struct {
	CheckedAt  time.Time                `json:"checked_at"`
	Checks     []pipelineStatusCheck    `json:"checks"`
	Recoveries []pipelineStatusRecovery `json:"recoveries"`
}

type pipelineStatusCheck struct {
	ID              string     `json:"id"`
	State           string     `json:"state"`
	LastPublishedAt *time.Time `json:"last_published_at,omitempty"`
	StaleSince      *time.Time `json:"stale_since,omitempty"`
}

type pipelineStatusRecovery struct {
	CheckID     string    `json:"check_id"`
	StaleSince  time.Time `json:"stale_since"`
	RecoveredAt time.Time `json:"recovered_at"`
}

type pipelineStatusObservation struct {
	id          string
	staleAfter  time.Duration
	publishedAt *time.Time
	known       bool
}

func refreshPipelineStatus(ctx context.Context) {
	checkedAt := time.Now().UTC()
	statusCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	bucket := gcsClient.Bucket(bucketName)
	targets := []struct {
		id, key    string
		staleAfter time.Duration
	}{
		{"published_kpis", publishedKPILatestKey, 48 * time.Hour},
		{"vehicle_locations", latestObjectKey, 10 * time.Minute},
		{"ridership", ridershipLatestObjectKey, 10 * time.Minute},
	}
	observations := make([]pipelineStatusObservation, 0, len(targets))
	var kpiPublishedAt int64
	var kpiKnown bool
	for _, target := range targets {
		obs := pipelineStatusObservation{id: target.id, staleAfter: target.staleAfter}
		attrs, err := bucket.Object(target.key).Attrs(statusCtx)
		switch {
		case err == nil:
			publishedAt := attrs.Created.UTC()
			obs.publishedAt = &publishedAt
			obs.known = true
		case errors.Is(err, storage.ErrObjectNotExist):
			obs.known = true
		default:
			slog.Warn("pipeline status check failed", "check", target.id, "err", err)
		}
		if target.key == publishedKPILatestKey {
			kpiKnown = obs.known
			if obs.publishedAt != nil {
				kpiPublishedAt = obs.publishedAt.Unix()
			}
		}
		observations = append(observations, obs)
	}
	if err := writePipelineStatus(statusCtx, bucket.Object(pipelineStatusKey), checkedAt, observations); err != nil {
		slog.Warn("publish pipeline status failed", "err", err)
	}
	if kpiKnown {
		metricCtx, cancelMetric := context.WithTimeout(ctx, 5*time.Second)
		defer cancelMetric()
		if err := emitGaugeInt(metricCtx, publishedKPILastPublication, kpiPublishedAt); err != nil {
			slog.Error("measure published KPI snapshot freshness failed", "err", err)
		}
	}
}

func writePipelineStatus(ctx context.Context, object *storage.ObjectHandle, checkedAt time.Time, observations []pipelineStatusObservation) error {
	var previous pipelineStatusSnapshot
	condition := storage.Conditions{DoesNotExist: true}
	reader, err := object.NewReader(ctx)
	switch {
	case err == nil:
		defer reader.Close()
		if err := json.NewDecoder(reader).Decode(&previous); err != nil {
			return fmt.Errorf("read previous status: %w", err)
		}
		if !checkedAt.After(previous.CheckedAt) {
			return nil
		}
		condition = storage.Conditions{GenerationMatch: reader.Attrs.Generation}
	case !errors.Is(err, storage.ErrObjectNotExist):
		return err
	}

	status := assemblePipelineStatus(previous, checkedAt, observations)
	payload, err := json.Marshal(status)
	if err != nil {
		return err
	}
	return writeJSONToObject(ctx, object.If(condition), payload)
}

func assemblePipelineStatus(previous pipelineStatusSnapshot, checkedAt time.Time, observations []pipelineStatusObservation) pipelineStatusSnapshot {
	status := pipelineStatusSnapshot{CheckedAt: checkedAt, Recoveries: []pipelineStatusRecovery{}}
	previousChecks := make(map[string]pipelineStatusCheck, len(previous.Checks))
	for _, check := range previous.Checks {
		previousChecks[check.ID] = check
	}
	for _, obs := range observations {
		prior := previousChecks[obs.id]
		check := pipelineStatusCheck{ID: obs.id, LastPublishedAt: obs.publishedAt, StaleSince: prior.StaleSince}
		if obs.known && obs.publishedAt != nil && check.StaleSince != nil && !obs.publishedAt.Before(*check.StaleSince) {
			status.Recoveries = append(status.Recoveries, pipelineStatusRecovery{obs.id, *check.StaleSince, *obs.publishedAt})
			check.StaleSince = nil
		}
		switch {
		case !obs.known:
			check.State = "unknown"
			check.LastPublishedAt = prior.LastPublishedAt
		case obs.publishedAt == nil:
			check.State = "missing"
			if check.StaleSince == nil {
				check.StaleSince = &checkedAt
			}
		case checkedAt.Sub(*obs.publishedAt) >= obs.staleAfter:
			check.State = "stale"
			if check.StaleSince == nil {
				staleSince := obs.publishedAt.Add(obs.staleAfter)
				check.StaleSince = &staleSince
			}
		default:
			check.State = "current"
			if check.StaleSince != nil {
				status.Recoveries = append(status.Recoveries, pipelineStatusRecovery{obs.id, *check.StaleSince, checkedAt})
			}
			check.StaleSince = nil
		}
		status.Checks = append(status.Checks, check)
	}
	status.Recoveries = append(status.Recoveries, previous.Recoveries...)
	slices.SortStableFunc(status.Recoveries, func(a, b pipelineStatusRecovery) int {
		return b.RecoveredAt.Compare(a.RecoveredAt)
	})
	status.Recoveries = status.Recoveries[:min(pipelineStatusRecoveryLimit, len(status.Recoveries))]
	return status
}
