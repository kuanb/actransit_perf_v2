package main

import (
	"testing"
	"time"
)

func TestPipelineStatusRecoveryWithAnotherOutageBetweenChecks(t *testing.T) {
	now := time.Date(2026, 12, 2, 18, 0, 0, 0, time.UTC)
	publication := now.Add(-10 * time.Minute)
	obs := pipelineStatusObservation{
		id: "vehicle_locations", staleAfter: 10 * time.Minute, publishedAt: &publication, known: true,
	}
	initial := assemblePipelineStatus(pipelineStatusSnapshot{}, now, []pipelineStatusObservation{obs})
	if check := initial.Checks[0]; check.State != "stale" || check.StaleSince == nil || !check.StaleSince.Equal(now) {
		t.Fatalf("check at the threshold = %+v", check)
	}

	unknown := obs
	unknown.known, unknown.publishedAt = false, nil
	unavailable := assemblePipelineStatus(initial, now.Add(time.Minute), []pipelineStatusObservation{unknown})
	if check := unavailable.Checks[0]; check.State != "unknown" || check.StaleSince == nil || !check.StaleSince.Equal(now) {
		t.Fatalf("check after a metadata read failure = %+v", check)
	}

	newPublication := now.Add(3 * time.Minute)
	obs.publishedAt = &newPublication
	next := assemblePipelineStatus(unavailable, now.Add(15*time.Minute), []pipelineStatusObservation{obs})
	if len(next.Recoveries) != 1 || !next.Recoveries[0].RecoveredAt.Equal(newPublication) {
		t.Fatalf("recoveries = %+v", next.Recoveries)
	}
	if check := next.Checks[0]; check.State != "stale" || check.StaleSince == nil || !check.StaleSince.Equal(now.Add(13*time.Minute)) {
		t.Fatalf("check after a second outage = %+v", check)
	}

	repeated := assemblePipelineStatus(next, now.Add(16*time.Minute), []pipelineStatusObservation{obs})
	if len(repeated.Recoveries) != 1 {
		t.Fatalf("same status recorded duplicate recoveries: %+v", repeated.Recoveries)
	}
}

func TestPipelineStatusMissingSnapshotBecomesCurrent(t *testing.T) {
	now := time.Date(2026, 12, 2, 18, 0, 0, 0, time.UTC)
	obs := pipelineStatusObservation{id: "published_kpis", staleAfter: 48 * time.Hour, known: true}
	missing := assemblePipelineStatus(pipelineStatusSnapshot{}, now, []pipelineStatusObservation{obs})
	if check := missing.Checks[0]; check.State != "missing" || check.LastPublishedAt != nil {
		t.Fatalf("missing snapshot = %+v", check)
	}

	publication := now.Add(24 * time.Hour)
	obs.publishedAt = &publication
	next := assemblePipelineStatus(missing, now.Add(25*time.Hour), []pipelineStatusObservation{obs})
	if check := next.Checks[0]; check.State != "current" || check.StaleSince != nil {
		t.Fatalf("check after publication = %+v", check)
	}
	if len(next.Recoveries) != 1 || !next.Recoveries[0].StaleSince.Equal(now) || !next.Recoveries[0].RecoveredAt.Equal(publication) {
		t.Fatalf("recoveries = %+v", next.Recoveries)
	}
}
