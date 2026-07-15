package fathom

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestEngineIngestsAndQueriesMultipleSegments(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	first := EncodeSegmentWithOptions(SyntheticEvents(120, 101), "seg-a", DefaultEncodeOptions())
	second := EncodeSegmentWithOptions(SyntheticEvents(140, 202), "seg-b", DefaultEncodeOptions())
	if _, err := engine.IngestSegment(first); err != nil {
		t.Fatalf("ingest first: %v", err)
	}
	if _, err := engine.IngestSegment(second); err != nil {
		t.Fatalf("ingest second: %v", err)
	}

	reopened, err := OpenEngine(engine.Root)
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	stats, err := reopened.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.SegmentCount != 2 {
		t.Fatalf("expected 2 segments, got %+v", stats)
	}
	if stats.EventCount != len(first.Events)+len(second.Events) {
		t.Fatalf("unexpected event count: %+v", stats)
	}

	merged, err := reopened.MergedSegment()
	if err != nil {
		t.Fatalf("merged: %v", err)
	}
	if len(merged.Events) != stats.EventCount {
		t.Fatalf("merged event count mismatch: %d vs %d", len(merged.Events), stats.EventCount)
	}
	if len(TopErrors(merged, 5)) == 0 {
		t.Fatal("expected cross-segment top errors")
	}
	queries, err := reopened.Queries()
	if err != nil {
		t.Fatalf("queries: %v", err)
	}
	if len(queries.P99LatencyByService) == 0 {
		t.Fatal("expected p99 query results")
	}

	traceID := firstTraceID(first)
	planned, err := reopened.QueriesWithPlan(QueryFilter{Kind: QueryTraceID, TraceID: traceID})
	if err != nil {
		t.Fatalf("planned trace query: %v", err)
	}
	if planned.Plan.SegmentsScanned != 1 || planned.Plan.SegmentsSkipped != 1 {
		t.Fatalf("expected trace query to prune one segment, got %+v", planned.Plan)
	}
	if !planned.Partial {
		t.Fatal("expected trace query to use partial compact reads")
	}
	if len(planned.Results.TraceByID) == 0 {
		t.Fatal("expected trace query results")
	}
	if planned.RecordsRead != len(planned.Results.TraceByID) {
		t.Fatalf("records read should match trace result size: %+v", planned)
	}
	if planned.BytesRead == 0 {
		t.Fatalf("expected trace query byte accounting: %+v", planned)
	}

	errorPlanned, err := reopened.QueriesWithPlan(QueryFilter{Kind: QueryTopErrors, ErrorsOnly: true})
	if err != nil {
		t.Fatalf("planned error query: %v", err)
	}
	if errorPlanned.Plan.SegmentsScanned == 0 {
		t.Fatalf("expected error query to scan at least one segment: %+v", errorPlanned.Plan)
	}
	if !errorPlanned.Partial {
		t.Fatal("expected error query to use partial compact reads")
	}
	if errorPlanned.RecordsRead == 0 || errorPlanned.RecordsRead >= stats.EventCount {
		t.Fatalf("expected error query to read subset of records, got %+v", errorPlanned)
	}
	if errorPlanned.BytesRead == 0 {
		t.Fatalf("expected error query byte accounting: %+v", errorPlanned)
	}

	servicePlanned, err := reopened.QueriesWithPlan(QueryFilter{Kind: QueryServiceP99, Service: "fraud"})
	if err != nil {
		t.Fatalf("planned service query: %v", err)
	}
	if !servicePlanned.Partial {
		t.Fatal("expected service query to use partial compact reads")
	}
	if servicePlanned.RecordsRead == 0 || servicePlanned.RecordsRead >= stats.EventCount {
		t.Fatalf("expected service query to read subset of records, got %+v", servicePlanned)
	}
	if servicePlanned.BytesRead == 0 {
		t.Fatalf("expected service query byte accounting: %+v", servicePlanned)
	}
	if _, ok := servicePlanned.Results.P99LatencyByService["fraud"]; !ok {
		t.Fatalf("expected fraud p99 result: %+v", servicePlanned.Results)
	}

	bundle, err := reopened.Explain(ExplainFilter{Service: "payment", MetricName: "latency_p99", Limit: 3})
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	if bundle.Service != "payment" || len(bundle.SlowTraces) == 0 {
		t.Fatalf("expected payment slow traces: %+v", bundle)
	}
	if len(bundle.CandidateCauses) == 0 || len(bundle.Evidence) == 0 {
		t.Fatalf("expected candidate causes and evidence: %+v", bundle)
	}
	if !bundle.Partial || bundle.RecordsRead == 0 || bundle.RecordsRead >= 30 {
		t.Fatalf("expected partial explain reads: %+v", bundle)
	}
	if !bundle.IndexOnly {
		t.Fatalf("expected index-only explain path: %+v", bundle)
	}
	if bundle.BytesRead != 0 {
		t.Fatalf("index-only explain should not read compact event bytes: %+v", bundle)
	}

	recall, err := reopened.ExplainRecall(ExplainFilter{Service: "payment", MetricName: "latency_p99", Limit: 3})
	if err != nil {
		t.Fatalf("explain recall: %v", err)
	}
	if recall.SlowTraceRecall != 1 || recall.RelatedLogRecall != 1 || !recall.TopCandidateMatch {
		t.Fatalf("expected exact explain recall on synthetic data: %+v", recall)
	}
	if !recall.IndexedIndexOnly || recall.IndexedBytesRead != 0 || recall.FullRecordsRead != stats.EventCount {
		t.Fatalf("unexpected explain recall accounting: %+v", recall)
	}

	readiness, err := reopened.Readiness(ExplainFilter{Service: "payment", MetricName: "latency_p99", Limit: 3})
	if err != nil {
		t.Fatalf("readiness: %v", err)
	}
	if !readiness.ReadyForProject {
		t.Fatalf("expected synthetic readiness gate to pass: %+v", readiness)
	}
}

func TestEngineConcurrentIngestPreservesCatalogEntries(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	segments := []Segment{
		EncodeSegmentWithOptions(SyntheticEvents(20, 701), "concurrent-a", DefaultEncodeOptions()),
		EncodeSegmentWithOptions(SyntheticEvents(20, 702), "concurrent-b", DefaultEncodeOptions()),
		EncodeSegmentWithOptions(SyntheticEvents(20, 703), "concurrent-c", DefaultEncodeOptions()),
	}

	var wg sync.WaitGroup
	errs := make(chan error, len(segments))
	for _, segment := range segments {
		segment := segment
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := engine.IngestSegment(segment)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
	}

	reopened, err := OpenEngine(engine.Root)
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	stats, err := reopened.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.SegmentCount != len(segments) {
		t.Fatalf("expected %d catalog entries, got %+v", len(segments), stats)
	}
}

func TestCatalogReadsAreConsistentDuringWrites(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	catalog := Catalog{FormatVersion: "cros-engine-0"}
	for i := range 4000 {
		catalog.Segments = append(catalog.Segments, CatalogEntry{
			SegmentID: StableID("consistency", i),
			Path:      "segments/" + StableID("consistency", i),
			CreatedAt: "2026-07-10T00:00:00Z",
		})
	}
	if err := engine.writeCatalog(catalog); err != nil {
		t.Fatalf("seed catalog: %v", err)
	}

	stop := make(chan struct{})
	var writerErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(stop)
		for range 40 {
			if err := engine.writeCatalog(catalog); err != nil {
				writerErr = err
				return
			}
		}
	}()

	for {
		select {
		case <-stop:
			wg.Wait()
			if writerErr != nil {
				t.Fatalf("writer: %v", writerErr)
			}
			return
		default:
		}
		loaded, err := engine.LoadCatalog()
		if err != nil {
			t.Fatalf("torn catalog read during concurrent write: %v", err)
		}
		if len(loaded.Segments) != len(catalog.Segments) {
			t.Fatalf("partial catalog read: got %d segments, want %d", len(loaded.Segments), len(catalog.Segments))
		}
	}
}

func TestUnseenServiceIsLearnedFromStore(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	span := func(id, service string) EventAtom {
		end := baseTS + 50_000_000
		return EventAtom{
			EventID:       id,
			TsStartNS:     baseTS,
			TsEndNS:       &end,
			SignalKind:    SignalSpan,
			ServiceName:   service,
			TraceID:       "trace-" + id,
			SpanID:        "span-" + id,
			OperationName: "GET /x",
			StatusCode:    "ok",
		}
	}

	if _, err := engine.IngestEvents("seg-first", []EventAtom{span("a1", "alpha")}, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest first: %v", err)
	}
	entry, err := engine.IngestEvents("seg-second", []EventAtom{span("a2", "alpha"), span("b1", "beta")}, DefaultEncodeOptions())
	if err != nil {
		t.Fatalf("ingest second: %v", err)
	}

	segment, err := engine.LoadSegment(entry)
	if err != nil {
		t.Fatalf("load second segment: %v", err)
	}
	reasons := map[string]string{}
	for _, retained := range segment.Events {
		reasons[retained.Event.ServiceName] = retained.Reason
	}
	if strings.Contains(reasons["alpha"], "unseen_service") {
		t.Fatalf("alpha was already known to the store, got reason %q", reasons["alpha"])
	}
	if !strings.Contains(reasons["beta"], "unseen_service") {
		t.Fatalf("beta is new to the store, expected unseen_service, got %q", reasons["beta"])
	}
}

func TestKnownServicesAreCachedAfterOpen(t *testing.T) {
	root := t.TempDir()
	engine, err := OpenEngine(root)
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	end := baseTS + 10_000_000
	alpha := EventAtom{EventID: "cache-alpha", TsStartNS: baseTS, TsEndNS: &end, SignalKind: SignalSpan, ServiceName: "alpha", TraceID: "cache-trace-a", SpanID: "cache-span-a"}
	entry, err := engine.IngestEvents("cache-first", []EventAtom{alpha}, DefaultEncodeOptions())
	if err != nil {
		t.Fatalf("ingest alpha: %v", err)
	}

	reopened, err := OpenEngine(root)
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	if err := os.Remove(filepath.Join(root, entry.Path, "segment_index.bin")); err != nil {
		t.Fatalf("remove index after cache warmup: %v", err)
	}
	services, err := reopened.KnownServices()
	if err != nil || len(services) != 1 || services[0] != "alpha" {
		t.Fatalf("known services must come from the engine cache, got %v err=%v", services, err)
	}

	betaEnd := baseTS + 20_000_000
	beta := EventAtom{EventID: "cache-beta", TsStartNS: baseTS + 10_000_000, TsEndNS: &betaEnd, SignalKind: SignalSpan, ServiceName: "beta", TraceID: "cache-trace-b", SpanID: "cache-span-b"}
	if _, err := reopened.IngestEvents("cache-second", []EventAtom{beta}, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest must not rescan old segment indexes: %v", err)
	}
}

func TestExclusiveRankingBlamesChildNotRoot(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	var events []EventAtom
	for i := range 3 {
		traceID := StableID("excl-trace", i)
		rootID := StableID("excl-root", i)
		childID := StableID("excl-child", i)
		rootEnd := baseTS + int64(i)*10_000_000 + 500_000_000
		childStart := baseTS + int64(i)*10_000_000 + 5_000_000
		childEnd := childStart + 480_000_000
		rootStart := baseTS + int64(i)*10_000_000
		events = append(events,
			EventAtom{
				EventID: StableID("excl-root-span", i), TsStartNS: rootStart, TsEndNS: &rootEnd,
				SignalKind: SignalSpan, ServiceName: "frontend", TraceID: traceID, SpanID: rootID,
				OperationName: "GET /", StatusCode: "ok",
			},
			EventAtom{
				EventID: StableID("excl-child-span", i), TsStartNS: childStart, TsEndNS: &childEnd,
				SignalKind: SignalSpan, ServiceName: "backend", TraceID: traceID, SpanID: childID,
				ParentSpanID: rootID, OperationName: "SELECT orders", StatusCode: "ok",
			},
		)
	}
	if _, err := engine.IngestEvents("excl-seg", events, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest: %v", err)
	}

	exclusive, err := engine.Explain(ExplainFilter{Service: "frontend", Limit: 5})
	if err != nil {
		t.Fatalf("explain exclusive: %v", err)
	}
	if len(exclusive.CandidateCauses) == 0 || exclusive.CandidateCauses[0].Service != "backend" {
		t.Fatalf("exclusive ranking must blame the child span's service, got %+v", exclusive.CandidateCauses)
	}

	inclusive, err := engine.Explain(ExplainFilter{Service: "frontend", Limit: 5, Ranking: "inclusive"})
	if err != nil {
		t.Fatalf("explain inclusive: %v", err)
	}
	if len(inclusive.CandidateCauses) == 0 || inclusive.CandidateCauses[0].Service != "frontend" {
		t.Fatalf("inclusive ranking keeps the legacy root-first order, got %+v", inclusive.CandidateCauses)
	}
}

func TestEngineIngestWritesOnlyLeanArtifacts(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	entry, err := engine.IngestEvents("lean-seg", SyntheticEvents(60, 42), DefaultEncodeOptions())
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	dir := filepath.Join(engine.Root, entry.Path)
	for _, required := range []string{"compact_cros.bin", "compact_file_index.bin", "segment_index.bin", "incident_index.bin"} {
		if _, err := os.Stat(filepath.Join(dir, required)); err != nil {
			t.Fatalf("missing hot-path artifact %s: %v", required, err)
		}
	}
	for _, research := range []string{"flat_events.parquet", "event_atoms.json", "experiment_report.md", "query_parity.json"} {
		if _, err := os.Stat(filepath.Join(dir, research)); err == nil {
			t.Fatalf("research artifact %s must not be written by serving ingest", research)
		}
	}
}

func TestDegradationRankingPrefersChangedOperation(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}

	injectNS := baseTS + 600_000_000_000 // fault at +10min
	mkTrace := func(i int, start int64, stableMS, suspectMS int64) []EventAtom {
		traceID := StableID("deg-trace", start, i)
		rootID := StableID("deg-root", start, i)
		rootEnd := start + (stableMS+suspectMS+20)*1_000_000
		stableEnd := start + stableMS*1_000_000
		suspectStart := start + stableMS*1_000_000
		suspectEnd := suspectStart + suspectMS*1_000_000
		return []EventAtom{
			{EventID: StableID("deg-root-span", start, i), TsStartNS: start, TsEndNS: &rootEnd,
				SignalKind: SignalSpan, ServiceName: "entry", TraceID: traceID, SpanID: rootID,
				OperationName: "GET /api", StatusCode: "ok"},
			{EventID: StableID("deg-stable-span", start, i), TsStartNS: start + 1000, TsEndNS: &stableEnd,
				SignalKind: SignalSpan, ServiceName: "warehouse", TraceID: traceID, SpanID: StableID("deg-stable", start, i),
				ParentSpanID: rootID, OperationName: "SELECT inventory", StatusCode: "ok"},
			{EventID: StableID("deg-suspect-span", start, i), TsStartNS: suspectStart, TsEndNS: &suspectEnd,
				SignalKind: SignalSpan, ServiceName: "pricing", TraceID: traceID, SpanID: StableID("deg-suspect", start, i),
				ParentSpanID: rootID, OperationName: "POST /quote", StatusCode: "ok"},
		}
	}

	var pre, post []EventAtom
	for i := range 20 {
		// before the fault: warehouse chronically slow (300ms), pricing fast (10ms)
		pre = append(pre, mkTrace(i, baseTS+int64(i)*1_000_000_000, 300, 10)...)
		// after the fault: warehouse unchanged, pricing degraded to 200ms
		post = append(post, mkTrace(i, injectNS+int64(i)*1_000_000_000, 300, 200)...)
	}
	if _, err := engine.IngestEvents("deg-pre", pre, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest pre: %v", err)
	}
	if _, err := engine.IngestEvents("deg-post", post, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest post: %v", err)
	}

	absolute, err := engine.Explain(ExplainFilter{Service: "entry", StartNS: injectNS, Limit: 5})
	if err != nil {
		t.Fatalf("explain exclusive: %v", err)
	}
	if absolute.CandidateCauses[0].Service != "warehouse" {
		t.Fatalf("sanity: absolute self time favors the chronically slow op, got %+v", absolute.CandidateCauses)
	}

	contrast, err := engine.Explain(ExplainFilter{Service: "entry", StartNS: injectNS, Limit: 5, Ranking: "degradation"})
	if err != nil {
		t.Fatalf("explain degradation: %v", err)
	}
	top := contrast.CandidateCauses[0]
	if top.Service != "pricing" {
		t.Fatalf("degradation ranking must surface the changed operation, got %+v", contrast.CandidateCauses)
	}
	if top.DegradationRatio < 5 {
		t.Fatalf("pricing degraded ~20x, ratio too low: %+v", top)
	}

	recall, err := engine.ExplainRecall(ExplainFilter{Service: "entry", StartNS: injectNS, Limit: 5, Ranking: "degradation"})
	if err != nil {
		t.Fatalf("degradation recall: %v", err)
	}
	if !recall.TopCandidateMatch || recall.CandidateCauseRecall != 1 {
		t.Fatalf("indexed and full degradation ranking must share one baseline: %+v", recall)
	}
}

func TestDegradationRankingRequiresStart(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	if _, err := engine.Explain(ExplainFilter{Service: "svc", Ranking: "degradation"}); err == nil {
		t.Fatal("expected degradation without start_ns to fail")
	}
}

func TestExclusiveRankingJoinsTraceAcrossSegments(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	rootEnd := baseTS + 500_000_000
	childEnd := baseTS + 490_000_000
	root := EventAtom{
		EventID: "split-root-event", TsStartNS: baseTS, TsEndNS: &rootEnd,
		SignalKind: SignalSpan, ServiceName: "frontend", TraceID: "split-trace", SpanID: "split-root",
		OperationName: "GET /", StatusCode: "ok",
	}
	child := EventAtom{
		EventID: "split-child-event", TsStartNS: baseTS + 10_000_000, TsEndNS: &childEnd,
		SignalKind: SignalSpan, ServiceName: "database", TraceID: "split-trace", SpanID: "split-child",
		ParentSpanID: "split-root", OperationName: "SELECT orders", StatusCode: "ok",
	}
	if _, err := engine.IngestEvents("split-root-segment", []EventAtom{root}, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest root: %v", err)
	}
	if _, err := engine.IngestEvents("split-child-segment", []EventAtom{child}, DefaultEncodeOptions()); err != nil {
		t.Fatalf("ingest child: %v", err)
	}

	bundle, err := engine.Explain(ExplainFilter{Service: "frontend", Limit: 5})
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	if len(bundle.CandidateCauses) == 0 || bundle.CandidateCauses[0].Service != "database" {
		t.Fatalf("cross-segment child must outrank its parent, got %+v", bundle.CandidateCauses)
	}
	recall, err := engine.ExplainRecall(ExplainFilter{Service: "frontend", Limit: 5})
	if err != nil {
		t.Fatalf("explain recall: %v", err)
	}
	if !recall.TopCandidateMatch || recall.CandidateCauseRecall != 1 {
		t.Fatalf("full reconstruction must expand the same cross-segment trace context: %+v", recall)
	}
}

func TestLegacyIncidentIndexRebuildsFromCompactSegment(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	rootEnd := baseTS + 500_000_000
	childEnd := baseTS + 490_000_000
	events := []EventAtom{
		{EventID: "legacy-root", TsStartNS: baseTS, TsEndNS: &rootEnd, SignalKind: SignalSpan, ServiceName: "frontend", TraceID: "legacy-trace", SpanID: "legacy-root", OperationName: "GET /", StatusCode: "ok"},
		{EventID: "legacy-child", TsStartNS: baseTS + 10_000_000, TsEndNS: &childEnd, SignalKind: SignalSpan, ServiceName: "database", TraceID: "legacy-trace", SpanID: "legacy-child", ParentSpanID: "legacy-root", OperationName: "SELECT", StatusCode: "ok"},
	}
	entry, err := engine.IngestEvents("legacy-segment", events, DefaultEncodeOptions())
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	dir := filepath.Join(engine.Root, entry.Path)
	legacy := BuildIncidentIndex(EncodeSegment(events, "legacy-segment"))
	legacy.FormatVersion = "cros-incident-index-v0"
	for service, anchors := range legacy.ServiceSpans {
		for i := range anchors {
			anchors[i].SpanID = ""
			anchors[i].ParentSpanID = ""
			anchors[i].TsEndNS = 0
			anchors[i].ExclusiveLatencyMS = 0
		}
		legacy.ServiceSpans[service] = anchors
	}
	if err := WriteIncidentIndex(legacy, dir); err != nil {
		t.Fatalf("write legacy json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "incident_index.bin"), []byte("CROS0INC"), 0o644); err != nil {
		t.Fatalf("write legacy binary marker: %v", err)
	}

	loaded, err := ReadBestIncidentIndex(dir)
	if err != nil {
		t.Fatalf("read best: %v", err)
	}
	if loaded.FormatVersion != "cros-incident-index-v2" || len(loaded.TraceSpans["legacy-trace"]) != 2 {
		t.Fatalf("expected v2 index rebuilt from compact segment, got %+v", loaded)
	}
	if loaded.TraceSpans["legacy-trace"][0].SpanID == "" {
		t.Fatalf("rebuilt anchors must restore span identity: %+v", loaded.TraceSpans["legacy-trace"])
	}
}
