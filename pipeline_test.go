package fathom

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncodeSegmentFindsMotifsEdgesAndResiduals(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(160, 11), "test-segment")
	if len(segment.Motifs) == 0 {
		t.Fatal("expected at least one motif")
	}
	if len(segment.Edges) == 0 {
		t.Fatal("expected causal edges")
	}

	classes := map[RetentionClass]bool{}
	for _, event := range segment.Events {
		classes[event.Retention] = true
	}
	if !classes[RetainMotifDelta] {
		t.Fatal("expected motif-delta events")
	}
	if !classes[RetainResidual] && !classes[RetainRawEpisode] {
		t.Fatal("expected residual or raw-episode events")
	}
}

func TestSyntheticSeedsProduceDistinctTraceIDs(t *testing.T) {
	first := SyntheticEvents(40, 1)
	second := SyntheticEvents(40, 2)
	seen := map[string]bool{}
	for _, event := range first {
		if event.TraceID != "" {
			seen[event.TraceID] = true
		}
	}
	for _, event := range second {
		if event.TraceID != "" && seen[event.TraceID] {
			t.Fatalf("trace id collision across seeds: %s", event.TraceID)
		}
	}
}

func TestLogEdgePointsFromSpanToLog(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(80, 3), "edge-test")
	events := map[string]EventAtom{}
	for _, retained := range segment.Events {
		events[retained.Event.EventID] = retained.Event
	}
	for _, edge := range segment.Edges {
		if edge.EdgeType != EdgeHappensBefore {
			continue
		}
		src := events[edge.SrcEventID]
		dst := events[edge.DstEventID]
		if src.SignalKind != SignalSpan || dst.SignalKind != SignalLog {
			t.Fatalf("expected span->log edge, got %s->%s", src.SignalKind, dst.SignalKind)
		}
		return
	}
	t.Fatal("expected at least one span->log edge")
}

func TestWriteSegmentEmitsArtifacts(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(80, 3), "test-segment")
	out := t.TempDir()
	if err := WriteSegment(segment, out); err != nil {
		t.Fatalf("write segment: %v", err)
	}

	for _, name := range []string{
		"manifest.json",
		"event_atoms.json",
		"causal_edges.json",
		"compact_cros.bin",
		"compact_file_index.bin",
		"compact_file_index.json",
		"compact_reconstruction.json",
		"compact_stats.json",
		"experiment_report.md",
		"flat_events.json",
		"flat_events.parquet",
		"incident_index.bin",
		"incident_index.json",
		"motif_dictionary.json",
		"physical_size_model.json",
		"query_certificates.json",
		"query_results.json",
		"query_parity.json",
		"segment_index.bin",
		"segment_index.json",
		"size_comparison.json",
		"summary.json",
		"utility_report.json",
	} {
		info, err := os.Stat(filepath.Join(out, name))
		if err != nil {
			t.Fatalf("expected %s: %v", name, err)
		}
		if info.Size() == 0 {
			t.Fatalf("expected %s to be non-empty", name)
		}
	}
}

func TestWriteCompactCROS(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(200, 31), "compact-segment")
	dir := t.TempDir()
	path := filepath.Join(dir, "compact_cros.bin")
	index, err := WriteCompactCROSWithIndex(segment, path)
	if err != nil {
		t.Fatalf("write compact cros: %v", err)
	}
	if err := WriteCompactFileIndex(index, dir); err != nil {
		t.Fatalf("write compact index: %v", err)
	}
	if err := WriteCompactFileIndexBinary(index, dir); err != nil {
		t.Fatalf("write compact binary index: %v", err)
	}
	binaryIndex, err := ReadCompactFileIndexBinary(dir)
	if err != nil {
		t.Fatalf("read compact binary index: %v", err)
	}
	if len(binaryIndex.Events) != len(index.Events) {
		t.Fatalf("binary index event count mismatch: %d vs %d", len(binaryIndex.Events), len(index.Events))
	}
	if CompactIndexBytesForOrdinals(binaryIndex, binaryIndex.ByTrace[firstTraceID(segment)]) == 0 {
		t.Fatal("expected compact index byte accounting for trace")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat compact cros: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("expected compact cros file to be non-empty")
	}
	decoded, err := ReadCompactCROS(path)
	if err != nil {
		t.Fatalf("read compact cros: %v", err)
	}
	if len(decoded.Events) != len(segment.Events) {
		t.Fatalf("expected %d decoded events, got %d", len(segment.Events), len(decoded.Events))
	}
	if len(decoded.Edges) != len(segment.Edges) {
		t.Fatalf("expected %d decoded edges, got %d", len(segment.Edges), len(decoded.Edges))
	}
	report := QueryParityBetween(segment, decoded)
	if !report.AllExact {
		t.Fatalf("expected compact reconstruction query parity: %+v", report)
	}

	traceID := firstTraceID(segment)
	partial, err := ReadCompactTraceByID(path, index, traceID)
	if err != nil {
		t.Fatalf("partial trace read: %v", err)
	}
	full := TraceByID(decoded, traceID)
	if len(partial) != len(full) {
		t.Fatalf("partial trace length mismatch: %d vs %d", len(partial), len(full))
	}
}

func TestSegmentIndexBinaryRoundTrip(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(120, 33), "segment-index")
	index := BuildSegmentIndex(segment)
	dir := t.TempDir()
	if err := WriteSegmentIndex(index, dir); err != nil {
		t.Fatalf("write json segment index: %v", err)
	}
	if err := WriteSegmentIndexBinary(index, dir); err != nil {
		t.Fatalf("write binary segment index: %v", err)
	}
	loaded, err := ReadBestSegmentIndex(dir)
	if err != nil {
		t.Fatalf("read best segment index: %v", err)
	}
	if loaded.SegmentID != index.SegmentID || loaded.EventCount != index.EventCount || loaded.EdgeCount != index.EdgeCount {
		t.Fatalf("segment index mismatch: %+v vs %+v", loaded, index)
	}
	if len(loaded.Services) != len(index.Services) || len(loaded.TraceIDs) != len(index.TraceIDs) {
		t.Fatalf("segment index dimensions mismatch: %+v vs %+v", loaded, index)
	}
}

func TestIncidentIndexBinaryRoundTrip(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(140, 35), "incident-index")
	index := BuildIncidentIndex(segment)
	dir := t.TempDir()
	if err := WriteIncidentIndex(index, dir); err != nil {
		t.Fatalf("write json incident index: %v", err)
	}
	if err := WriteIncidentIndexBinary(index, dir); err != nil {
		t.Fatalf("write binary incident index: %v", err)
	}
	loaded, err := ReadBestIncidentIndex(dir)
	if err != nil {
		t.Fatalf("read best incident index: %v", err)
	}
	if loaded.SegmentID != index.SegmentID {
		t.Fatalf("incident segment mismatch: %+v vs %+v", loaded, index)
	}
	if len(loaded.ServiceSpans["payment"]) == 0 {
		t.Fatalf("expected payment span anchors: %+v", loaded)
	}
	if len(loaded.ErrorLogs) == 0 {
		t.Fatalf("expected error log anchors: %+v", loaded)
	}
}

func TestQueryParity(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(220, 41), "parity-segment")
	report := QueryParity(segment)
	if !report.AllExact {
		t.Fatalf("expected exact query parity: %+v", report)
	}
}

func TestNormalizeErrorBodyGroupsDynamicValues(t *testing.T) {
	left := "cache miss key=user:2427 fetching from origin req_id=e75e43ba-f3db-0f21-d0ff-6f9746ac20a7"
	right := "cache miss key=user:61 fetching from origin req_id=e06ee411-bbbb-a165-1f24-a1665a4cd279"
	if NormalizeErrorBody(left) != NormalizeErrorBody(right) {
		t.Fatalf("expected normalized bodies to match: %q vs %q", NormalizeErrorBody(left), NormalizeErrorBody(right))
	}
}

func TestWriteFlatParquet(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(120, 5), "parquet-segment")
	path := filepath.Join(t.TempDir(), "flat_events.parquet")
	if err := WriteFlatParquet(segment, path); err != nil {
		t.Fatalf("write parquet: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat parquet: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("expected parquet file to be non-empty")
	}
}

func TestPhysicalSizeModelIsLogicalNotVerboseJSON(t *testing.T) {
	segment := EncodeSegment(SyntheticEvents(300, 7), "size-model")
	model, err := EstimatePhysicalSize(segment)
	if err != nil {
		t.Fatalf("estimate physical size: %v", err)
	}
	if model.FlatJSONBytes == 0 || model.LogicalCROSBytes == 0 {
		t.Fatalf("expected non-zero model: %+v", model)
	}
	if model.VerboseSegmentJSONSize <= model.LogicalCROSBytes {
		t.Fatalf("expected verbose JSON to exceed logical model: %+v", model)
	}
}

func TestLoadOTLPJSONFixture(t *testing.T) {
	events, err := LoadOTLPJSON(filepath.Join("fixtures", "otlp-mini.json"))
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("expected 4 events, got %d", len(events))
	}

	segment := EncodeSegment(events, "fixture-segment")
	if len(TraceByID(segment, "trace-a")) != 3 {
		t.Fatalf("expected trace-a to include two spans and one log")
	}
	if len(TopErrors(segment, 5)) == 0 {
		t.Fatal("expected fixture error counts")
	}
	comparison, err := CompareSizes(segment)
	if err != nil {
		t.Fatalf("compare sizes: %v", err)
	}
	if comparison.FlatBytes == 0 || comparison.SegmentBytes == 0 {
		t.Fatalf("expected non-zero size comparison: %+v", comparison)
	}
	utility := EvaluateUtility(events, segment)
	if utility.EventIDRecall != 1 {
		t.Fatalf("expected full event recall in CROS-0, got %+v", utility)
	}
	if utility.ErrorDebugRetentionRecall != 1 {
		t.Fatalf("expected error/debug events retained as residual/raw, got %+v", utility)
	}
}

func TestSyntheticOTLPRoundTrip(t *testing.T) {
	events := SyntheticEvents(120, 19)
	path := filepath.Join(t.TempDir(), "synthetic-otlp.json")
	if err := WriteOTLPJSONFixture(events, path); err != nil {
		t.Fatalf("write otlp fixture: %v", err)
	}
	loaded, err := LoadOTLPJSON(path)
	if err != nil {
		t.Fatalf("load generated otlp: %v", err)
	}
	if len(loaded) != len(events) {
		t.Fatalf("expected %d events after round trip, got %d", len(events), len(loaded))
	}
}

func TestRunAblation(t *testing.T) {
	events := SyntheticEvents(180, 23)
	report, err := RunAblation(events)
	if err != nil {
		t.Fatalf("run ablation: %v", err)
	}
	if len(report.Runs) == 0 {
		t.Fatal("expected ablation runs")
	}
	if report.BestByLogicalSize == nil {
		t.Fatal("expected best logical-size run")
	}
}

func TestEventLatencyPrefersTimestampsOverAttribute(t *testing.T) {
	end := baseTS + 250_000_000
	span := EventAtom{
		EventID:    "lat-ts",
		TsStartNS:  baseTS,
		TsEndNS:    &end,
		SignalKind: SignalSpan,
		Attrs:      map[string]any{"latency_ms": 5.0},
	}
	latency, ok := eventLatencyMS(span)
	if !ok || latency != 250 {
		t.Fatalf("expected 250ms from timestamps, got %v ok=%v", latency, ok)
	}

	noEnd := EventAtom{EventID: "lat-attr", TsStartNS: baseTS, SignalKind: SignalSpan, Attrs: map[string]any{"latency_ms": 5.0}}
	latency, ok = eventLatencyMS(noEnd)
	if !ok || latency != 5 {
		t.Fatalf("expected 5ms attribute fallback, got %v ok=%v", latency, ok)
	}

	bare := EventAtom{EventID: "lat-none", TsStartNS: baseTS, SignalKind: SignalSpan}
	if _, ok := eventLatencyMS(bare); ok {
		t.Fatal("expected no latency without timestamps or attribute")
	}
}

func TestSpansWithoutLatencyAttributeAreVisibleToEngine(t *testing.T) {
	end := baseTS + 180_000_000
	events := []EventAtom{{
		EventID:       "real-otlp-span",
		TsStartNS:     baseTS,
		TsEndNS:       &end,
		SignalKind:    SignalSpan,
		ServiceName:   "realsvc",
		TraceID:       "trace-real",
		SpanID:        "span-real",
		OperationName: "GET /real",
		StatusCode:    "ok",
	}}
	segment := EncodeSegmentWithOptions(events, "real-seg", DefaultEncodeOptions())

	p99 := P99LatencyByService(segment)
	if p99["realsvc"] != 180 {
		t.Fatalf("expected p99 180ms from timestamps, got %+v", p99)
	}
	index := BuildIncidentIndex(segment)
	if len(index.ServiceSpans["realsvc"]) != 1 {
		t.Fatalf("expected incident anchor for span without latency attr, got %+v", index.ServiceSpans)
	}
	if index.ServiceSpans["realsvc"][0].LatencyMS != 180 {
		t.Fatalf("expected anchor latency 180, got %+v", index.ServiceSpans["realsvc"][0])
	}
}

func TestOTLPJSONSpanWithoutEndGetsNoLatency(t *testing.T) {
	doc := []byte(`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc"}}]},"scopeSpans":[{"spans":[{"traceId":"t1","spanId":"s1","name":"op","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"","status":{}}]}]}]}`)
	events, err := LoadOTLPJSONBytes(doc)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if latency, ok := floatAttr(events[0].Attrs, "latency_ms"); ok {
		t.Fatalf("expected no latency_ms for span without end timestamp, got %v", latency)
	}
}

func TestScoreEventUnseenServiceAgainstKnownSet(t *testing.T) {
	event := EventAtom{SignalKind: SignalSpan, ServiceName: "beta", StatusCode: "ok"}
	known := map[string]bool{"alpha": true}

	_, reason := ScoreEvent(event, nil, known)
	if !strings.Contains(reason, "unseen_service") {
		t.Fatalf("beta not in known set, expected unseen_service, got %q", reason)
	}

	event.ServiceName = "alpha"
	_, reason = ScoreEvent(event, nil, known)
	if strings.Contains(reason, "unseen_service") {
		t.Fatalf("alpha is known, got %q", reason)
	}

	_, reason = ScoreEvent(event, nil, nil)
	if strings.Contains(reason, "unseen_service") {
		t.Fatalf("empty known set means no prior knowledge, got %q", reason)
	}
}

func TestMetricSignalsFilterByExactName(t *testing.T) {
	value := 10.0
	other := 20.0
	events := []EventAtom{
		{EventID: "m1", TsStartNS: baseTS, SignalKind: SignalMetric, ServiceName: "svc", MetricName: "requests_total", NumericValue: &value},
		{EventID: "m2", TsStartNS: baseTS, SignalKind: SignalMetric, ServiceName: "svc", MetricName: "queue_depth", NumericValue: &other},
	}

	all := metricSignals(events, ExplainFilter{Service: "svc"}, 10)
	if len(all) != 2 {
		t.Fatalf("empty metric filter must match all metrics, got %+v", all)
	}
	one := metricSignals(events, ExplainFilter{Service: "svc", MetricName: "queue_depth"}, 10)
	if len(one) != 1 || one[0].MetricName != "queue_depth" {
		t.Fatalf("expected only queue_depth, got %+v", one)
	}
	none := metricSignals(events, ExplainFilter{Service: "svc", MetricName: "latency_p99"}, 10)
	if len(none) != 0 {
		t.Fatalf("latency_p99 is a literal metric name, not a wildcard; got %+v", none)
	}
}

func TestExclusiveLatencyUsesUnionOfOverlappingChildren(t *testing.T) {
	rootEnd := baseTS + 100_000_000
	childEnd := baseTS + 90_000_000
	events := []EventAtom{
		{EventID: "root", TsStartNS: baseTS, TsEndNS: &rootEnd, SignalKind: SignalSpan, TraceID: "trace", SpanID: "root"},
		{EventID: "child-a", TsStartNS: baseTS + 10_000_000, TsEndNS: &childEnd, SignalKind: SignalSpan, TraceID: "trace", SpanID: "a", ParentSpanID: "root"},
		{EventID: "child-b", TsStartNS: baseTS + 20_000_000, TsEndNS: &childEnd, SignalKind: SignalSpan, TraceID: "trace", SpanID: "b", ParentSpanID: "root"},
	}

	exclusive := exclusiveLatencyBySpan(events)
	if got := exclusive[spanLatencyKey("trace", "root")]; got != 20 {
		t.Fatalf("overlapping children cover 80ms, root self time = 20ms; got %v", got)
	}
}
