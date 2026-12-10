package main

import (
	"archive/zip"
	"bytes"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/civil"
)

func testSchoolCalendar(date civil.Date) []schoolCalendarPeriod {
	return []schoolCalendarPeriod{{
		Name:      "test year",
		StartDate: date,
		EndDate:   civil.Date{Year: date.Year + 1, Month: date.Month, Day: date.Day},
		SourceURL: "https://example.com/calendar",
	}}
}

func TestValidateSchoolDefinitionsRejectsOverlaps(t *testing.T) {
	definitions := []schoolDefinition{{
		ID:   "school",
		Name: "School",
		Routes: []schoolRouteTarget{
			{RouteID: "1", StopIDs: []string{"S"}},
		},
		StartPeriods: []schoolStartPeriod{
			{
				ValidFrom:  civil.Date{Year: 2026, Month: 1, Day: 1},
				ValidUntil: civil.Date{Year: 2026, Month: 9, Day: 1},
				StartTime:  "08:30",
			},
			{
				ValidFrom: civil.Date{Year: 2026, Month: 8, Day: 1},
				StartTime: "08:45",
			},
		},
		CalendarPeriods: testSchoolCalendar(civil.Date{Year: 2026, Month: 1, Day: 1}),
	}}
	if err := validateSchoolDefinitions(definitions); err == nil {
		t.Fatal("expected overlapping periods to fail validation")
	}
}

func TestSchoolStartPeriodForUsesHalfOpenRange(t *testing.T) {
	periods := []schoolStartPeriod{
		{
			ValidFrom:  civil.Date{Year: 2026, Month: 1, Day: 1},
			ValidUntil: civil.Date{Year: 2026, Month: 9, Day: 1},
			StartTime:  "08:30",
		},
		{
			ValidFrom: civil.Date{Year: 2026, Month: 9, Day: 1},
			StartTime: "08:45",
		},
	}
	period, ok := schoolStartPeriodFor(civil.Date{Year: 2026, Month: 8, Day: 31}, periods)
	if !ok || period.StartTime != "08:30" {
		t.Fatalf("August period = %+v, %v", period, ok)
	}
	period, ok = schoolStartPeriodFor(civil.Date{Year: 2026, Month: 9, Day: 1}, periods)
	if !ok || period.StartTime != "08:45" {
		t.Fatalf("September period = %+v, %v", period, ok)
	}
}

func TestSchoolCalendarPeriodFor(t *testing.T) {
	tests := []struct {
		name string
		date civil.Date
		want bool
	}{
		{name: "first day", date: civil.Date{Year: 2026, Month: 8, Day: 18}, want: true},
		{name: "weekend", date: civil.Date{Year: 2026, Month: 8, Day: 22}, want: false},
		{name: "district holiday", date: civil.Date{Year: 2026, Month: 9, Day: 7}, want: false},
		{name: "minimum day", date: civil.Date{Year: 2026, Month: 10, Day: 22}, want: true},
		{name: "winter recess", date: civil.Date{Year: 2026, Month: 12, Day: 21}, want: false},
		{name: "classes reconvene", date: civil.Date{Year: 2027, Month: 1, Day: 4}, want: true},
		{name: "secondary work day", date: civil.Date{Year: 2027, Month: 1, Day: 19}, want: false},
		{name: "last day", date: civil.Date{Year: 2027, Month: 6, Day: 10}, want: true},
		{name: "summer", date: civil.Date{Year: 2027, Month: 6, Day: 11}, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, got := schoolCalendarPeriodFor(test.date, []schoolCalendarPeriod{wccusd2026SchoolYear})
			if got != test.want {
				t.Fatalf("schoolCalendarPeriodFor(%s) = %v, want %v", test.date, got, test.want)
			}
		})
	}
}

func TestDetectTripDepartures(t *testing.T) {
	cache := fixtureRouteCache()
	origin := cache.Routes["R1"].Stops["A"]
	t0 := time.Date(2026, 4, 24, 15, 0, 0, 0, time.UTC)

	t.Run("inside-to-outside crossing is confirmed", func(t *testing.T) {
		state := stateFile{InFlight: []inFlightTrip{{
			RouteID: "R1",
			TripID:  "T1",
			Probes: []probe{
				{TS: t0, Lat: origin.Lat, Lon: origin.Lon + 0.001},
				{TS: t0.Add(time.Minute), Lat: origin.Lat, Lon: origin.Lon + 0.003},
			},
		}}}
		var stats trackStats
		detectTripDepartures(&state, cache, &stats)
		trip := state.InFlight[0]
		if trip.DepartureConfidence != departureConfidenceConfirmed {
			t.Fatalf("confidence = %q", trip.DepartureConfidence)
		}
		if !trip.ActualDeparture.After(t0) || !trip.ActualDeparture.Before(t0.Add(time.Minute)) {
			t.Fatalf("departure = %v, want interpolated crossing", trip.ActualDeparture)
		}
	})

	t.Run("first probe outside is lower confidence", func(t *testing.T) {
		state := stateFile{InFlight: []inFlightTrip{{
			RouteID: "R1",
			TripID:  "T1",
			Probes:  []probe{{TS: t0, Lat: origin.Lat, Lon: origin.Lon + 0.003}},
		}}}
		detectTripDepartures(&state, cache, &trackStats{})
		trip := state.InFlight[0]
		if trip.DepartureConfidence != departureConfidenceFirstSeen {
			t.Fatalf("confidence = %q", trip.DepartureConfidence)
		}
		if !trip.ActualDeparture.Equal(t0) {
			t.Fatalf("departure = %v, want %v", trip.ActualDeparture, t0)
		}
	})
}

func TestDetectSchoolArrival(t *testing.T) {
	stop := gtfsStop{Lat: 0, Lon: 0}
	t0 := time.Date(2026, 4, 24, 15, 0, 0, 0, time.UTC)
	arrival, confidence, ok := detectSchoolArrival([]probe{
		{TS: t0, Lat: 0, Lon: 0.003},
		{TS: t0.Add(time.Minute), Lat: 0, Lon: 0.001},
	}, stop)
	if !ok {
		t.Fatal("arrival not detected")
	}
	if confidence != arrivalConfidenceConfirmed {
		t.Fatalf("confidence = %q", confidence)
	}
	if !arrival.After(t0) || !arrival.Before(t0.Add(time.Minute)) {
		t.Fatalf("arrival = %v, want interpolated crossing", arrival)
	}
}

func TestBuildSchoolStatsClassifiesArrivalAndDeparture(t *testing.T) {
	serviceDate := civil.Date{Year: 2026, Month: 4, Day: 24}
	start := schoolStartTimestamp(serviceDate, "08:30")
	scheduled := []scheduledSchoolTrip{{
		SchoolID:           "school",
		StartTime:          start,
		RouteID:            "1",
		TripID:             "T1",
		StopID:             "S",
		Stop:               gtfsStop{StopID: "S", Lat: 0, Lon: 0},
		ScheduledDeparture: start.Add(-time.Hour),
		ScheduledArrival:   start.Add(-15 * time.Minute),
	}}
	departure := start.Add(-40 * time.Minute)
	observations := map[string]schoolObservationSummary{
		"T1": {
			VehicleID:           "V1",
			ActualDeparture:     &departure,
			DepartureConfidence: departureConfidenceConfirmed,
			ObservedRunning:     true,
		},
	}
	probes := map[string][]probe{
		"T1": {
			{TS: start.Add(time.Minute), Lat: 0, Lon: 0.003},
			{TS: start.Add(3 * time.Minute), Lat: 0, Lon: 0.001},
		},
	}
	definitions := []schoolDefinition{{
		ID:              "school",
		Name:            "School",
		StartPeriods:    []schoolStartPeriod{{ValidFrom: serviceDate, StartTime: "08:30"}},
		CalendarPeriods: testSchoolCalendar(serviceDate),
		Routes:          []schoolRouteTarget{{RouteID: "1", StopIDs: []string{"S"}}},
	}}

	got := buildSchoolStats(serviceDate, scheduled, observations, probes, definitions)
	trip := got.Schools[0].Trips[0]
	if trip.DepartureStatus != "more_than_15_minutes_late" {
		t.Fatalf("departure status = %q", trip.DepartureStatus)
	}
	if trip.ArrivalStatus != "after_school_start" {
		t.Fatalf("arrival status = %q", trip.ArrivalStatus)
	}
	if got.Schools[0].ArrivalsAfterStart != 1 {
		t.Fatalf("late arrivals = %d", got.Schools[0].ArrivalsAfterStart)
	}
	if got.Schools[0].SchoolCalendarStart != serviceDate.String() || got.Schools[0].SchoolCalendarSource == "" {
		t.Fatalf("school calendar metadata = %+v", got.Schools[0])
	}
}

func TestLoadScheduledSchoolTrips(t *testing.T) {
	files := map[string]string{
		"trips.txt": "trip_id,route_id,service_id,direction_id\nT1,R1,WKDY,1\nT2,R1,WKDY,1\nT3,R2,WKDY,1\n",
		"stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
			"T1,07:30:00,07:30:00,O,1\nT1,08:15:00,08:15:00,S,2\n" +
			"T2,13:30:00,13:30:00,O,1\nT2,14:15:00,14:15:00,S,2\n" +
			"T3,07:30:00,07:30:00,O,1\nT3,08:15:00,08:15:00,S,2\n",
		"stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nO,Origin,0,0\nS,School,0,0.01\n",
	}
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	for name, body := range files {
		file, err := writer.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(buffer.Bytes()), int64(buffer.Len()))
	if err != nil {
		t.Fatal(err)
	}
	date := civil.Date{Year: 2026, Month: 4, Day: 24}
	definitions := []schoolDefinition{{
		ID:              "school",
		Name:            "School",
		StartPeriods:    []schoolStartPeriod{{ValidFrom: date, StartTime: "08:30"}},
		CalendarPeriods: testSchoolCalendar(date),
		Routes:          []schoolRouteTarget{{RouteID: "R1", StopIDs: []string{"S"}}},
	}}
	got, err := loadScheduledSchoolTrips(zr, date, map[string]struct{}{"WKDY": {}}, definitions)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].TripID != "T1" {
		t.Fatalf("scheduled trips = %+v, want T1", got)
	}
}

func TestSchoolJanuarySignup(t *testing.T) {
	fixture := func(feedStart, feedVersion, line667Start, line675HighSchool string) []byte {
		return buildSyntheticGTFSZip(t, func(files map[string]string) {
			files["feed_info.txt"] = "feed_start_date,feed_version\n" + feedStart + "," + feedVersion + "\n"
			files["calendar.txt"] = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
				"WKDY,1,1,1,1,1,0,0,20260809,20270403\n"
			files["trips.txt"] = "trip_id,route_id,service_id\n667AM,667,WKDY\n667PM,667,WKDY\n"
			files["stop_times.txt"] = "trip_id,stop_sequence,stop_id,arrival_time,departure_time\n" +
				fmt.Sprintf("667AM,1,5120,%s,%s\n", line667Start, line667Start) +
				"667AM,2,826,08:07:00,08:07:00\n667AM,3,5362,08:15:00,08:15:00\n" +
				"667PM,1,826,14:01:00,14:01:00\n667PM,2,5120,14:31:00,14:31:00\n"
			files["stops.txt"] = "stop_id,stop_name,stop_lat,stop_lon\n5120,Market and 6th,37.96,-122.36\n" +
				"5562,Richmond BART,37.94,-122.35\n5564,Richmond BART,37.94,-122.35\n" +
				"826,Ashbury and Eureka,37.91,-122.30\n827,Ashbury and Eureka,37.91,-122.30\n" +
				"5362,Donal and Norvell,37.92,-122.30\n"
			for i, clock := range []string{"07:34:00", "07:35:00"} {
				id := fmt.Sprintf("684AM%d", i)
				arrival := []string{"08:14:00", "08:15:00"}[i]
				files["trips.txt"] += id + ",684,WKDY\n"
				files["stop_times.txt"] += fmt.Sprintf("%s,1,5564,%s,%s\n%s,2,827,%s,%s\n", id, clock, clock, id, arrival, arrival)
			}
			for _, id := range []string{"675AM1", "675AM2"} {
				files["trips.txt"] += id + ",675,WKDY\n"
				files["stop_times.txt"] += fmt.Sprintf("%s,1,5562,07:29:00,07:29:00\n%s,2,826,%s,%s\n%s,3,5362,08:16:00,08:16:00\n",
					id, id, line675HighSchool, line675HighSchool, id)
			}
		})
	}
	fall := fixture("20260809", "S1000256", "07:29:00", "08:08:00")
	winter := fixture("20270110", "winter-preview-fixture", "07:23:00", "08:07:00")
	for _, tc := range []struct {
		firstDay int
		use      []byte
		reject   []byte
		version  string
		origin   string
		delay    float64
		status   string
	}{
		{4, fall, winter, "S1000256", "07:29", 11, "within_15_minutes"},
		{11, winter, fall, "winter-preview-fixture", "07:23", 17, "more_than_15_minutes_late"},
	} {
		for i := range 5 {
			date := civil.Date{Year: 2027, Month: 1, Day: tc.firstDay + i}
			t.Run(date.String(), func(t *testing.T) {
				ok, err := schoolGTFSSupportsServiceDate(tc.reject, date)
				if err != nil || ok {
					t.Fatalf("wrong signup matched %s: %v, %v", date, ok, err)
				}
				ok, err = schoolGTFSSupportsServiceDate(tc.use, date)
				if err != nil || !ok {
					t.Fatalf("right signup did not match %s: %v, %v", date, ok, err)
				}
				zr := openZipReader(t, tc.use)
				feed, err := readSchoolGTFSFeed(zr)
				if err != nil || feed.Version != tc.version {
					t.Fatalf("feed = %+v, %v; want %s", feed, err, tc.version)
				}
				services, err := loadActiveServices(zr, date)
				if err != nil {
					t.Fatal(err)
				}
				trips, err := loadScheduledSchoolTrips(zr, date, services, schoolDefinitions)
				if err != nil {
					t.Fatal(err)
				}
				actual := schoolStartTimestamp(date, "07:40")
				report := buildSchoolStats(date, trips, map[string]schoolObservationSummary{
					"667AM": {ActualDeparture: &actual, DepartureConfidence: departureConfidenceConfirmed},
				}, nil, schoolDefinitions)
				if len(report.Schools) != 2 || report.Schools[0].ScheduledTrips != 3 || report.Schools[1].ScheduledTrips != 2 {
					t.Fatalf("school trip counts = %+v", report.Schools)
				}
				for _, school := range report.Schools {
					if school.StartTimeLocal != "08:30" {
						t.Fatalf("%s bell = %s", school.SchoolID, school.StartTimeLocal)
					}
					for _, trip := range school.Trips {
						clocks := map[string][2]string{
							"667AM": {tc.origin, "08:07"}, "675AM1": {"07:29", "08:16"}, "675AM2": {"07:29", "08:16"},
							"684AM0": {"07:34", "08:14"}, "684AM1": {"07:35", "08:15"},
						}
						want := clocks[trip.TripID]
						if !trip.ScheduledDeparture.Equal(schoolStartTimestamp(date, want[0])) || !trip.ScheduledArrival.Equal(schoolStartTimestamp(date, want[1])) {
							t.Fatalf("trip %s times = %s / %s, want %v", trip.TripID, trip.ScheduledDeparture, trip.ScheduledArrival, want)
						}
						if trip.TripID == "667AM" && (trip.DepartureStatus != tc.status || trip.DepartureDelayMinutes == nil || *trip.DepartureDelayMinutes != tc.delay) {
							t.Fatalf("667 departure = %+v, want %s, %.0f minutes", trip, tc.status, tc.delay)
						}
					}
				}
			})
		}
	}
	for _, day := range []int{10, 18, 19} {
		date := civil.Date{Year: 2027, Month: 1, Day: day}
		if anySchoolInSession(date, schoolDefinitions) {
			t.Fatalf("%s should be excluded by the school calendar", date)
		}
	}
}
