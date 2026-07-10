package fathom

import (
	"fmt"
	"path/filepath"
	"sort"
)

type ExplainFilter struct {
	Service    string `json:"service,omitempty"`
	MetricName string `json:"metric_name,omitempty"`
	StartNS    int64  `json:"start_ns,omitempty"`
	EndNS      int64  `json:"end_ns,omitempty"`
	Limit      int    `json:"limit,omitempty"`
	// Ranking picks the candidate-cause order: "exclusive" (default) ranks by
	// self time so root spans stop absorbing child latency; "inclusive" keeps
	// the legacy total-latency order; "degradation" contrasts in-window self
	// time against the pre-window baseline of the same operation (requires
	// StartNS), so chronically slow but stable operations stop outranking the
	// operation that actually changed.
	Ranking string `json:"ranking,omitempty"`
}

type IncidentBundle struct {
	Service          string           `json:"service"`
	MetricName       string           `json:"metric_name"`
	StartNS          int64            `json:"start_ns,omitempty"`
	EndNS            int64            `json:"end_ns,omitempty"`
	Plan             QueryPlan        `json:"plan"`
	SlowThresholdMS  float64          `json:"slow_threshold_ms"`
	SlowTraces       []SlowTrace      `json:"slow_traces"`
	RelatedLogs      []IncidentLog    `json:"related_logs,omitempty"`
	MetricSignals    []MetricSignal   `json:"metric_signals,omitempty"`
	CandidateCauses  []CandidateCause `json:"candidate_causes"`
	Evidence         []string         `json:"evidence"`
	RecordsInspected int              `json:"records_inspected"`
	Partial          bool             `json:"partial"`
	IndexOnly        bool             `json:"index_only,omitempty"`
	RecordsRead      int              `json:"records_read,omitempty"`
	BytesRead        int64            `json:"bytes_read,omitempty"`
}

type SlowTrace struct {
	TraceID       string   `json:"trace_id"`
	Service       string   `json:"service"`
	OperationName string   `json:"operation_name"`
	LatencyMS     float64  `json:"latency_ms"`
	StatusCode    string   `json:"status_code,omitempty"`
	EventID       string   `json:"event_id"`
	Path          []string `json:"path"`
}

type IncidentLog struct {
	TraceID  string `json:"trace_id,omitempty"`
	Service  string `json:"service"`
	Severity int    `json:"severity_number,omitempty"`
	Body     string `json:"body"`
	EventID  string `json:"event_id"`
}

type MetricSignal struct {
	Service    string  `json:"service"`
	MetricName string  `json:"metric_name"`
	Value      float64 `json:"value"`
	EventID    string  `json:"event_id"`
}

type CandidateCause struct {
	Key           string  `json:"key"`
	Service       string  `json:"service"`
	OperationName string  `json:"operation_name,omitempty"`
	Count         int     `json:"count"`
	AvgLatencyMS  float64 `json:"avg_latency_ms,omitempty"`
	// ExclusiveAvgLatencyMS averages span self time (latency minus direct
	// children), the default ranking signal.
	ExclusiveAvgLatencyMS float64 `json:"exclusive_avg_latency_ms,omitempty"`
	// DegradationRatio is in-window exclusive latency over the pre-window
	// baseline for the same operation (populated by ranking=degradation).
	DegradationRatio float64 `json:"degradation_ratio,omitempty"`
	ErrorCount       int     `json:"error_count,omitempty"`
}

func (e *Engine) Explain(filter ExplainFilter) (IncidentBundle, error) {
	if filter.Limit <= 0 {
		filter.Limit = 5
	}
	var preStats map[string]opBaseline
	if filter.Ranking == "degradation" && filter.StartNS > 0 {
		var err error
		preStats, err = e.preWindowExclusiveStats(filter.StartNS)
		if err != nil {
			return IncidentBundle{}, err
		}
	}
	queryFilter := QueryFilter{
		Kind:    QueryAll,
		Service: filter.Service,
		StartNS: filter.StartNS,
		EndNS:   filter.EndNS,
	}
	plan, err := e.Plan(queryFilter)
	if err != nil {
		return IncidentBundle{}, err
	}
	if filter.Service == "" {
		segment, _, err := e.MergedPlannedSegment(queryFilter)
		if err != nil {
			return IncidentBundle{}, err
		}
		filter.Service = firstService(segment)
		return buildIncidentBundle(filter, plan, eventsFromSegment(segment), eventsFromSegment(segment), false, false, len(segment.Events), 0, preStats), nil
	}

	serviceEvents, traceEvents, recordsRead, bytesRead, err := e.explainPartialEvents(plan, filter)
	if err != nil || len(serviceEvents) == 0 {
		segment, _, loadErr := e.MergedPlannedSegment(queryFilter)
		if loadErr != nil {
			if err != nil {
				return IncidentBundle{}, err
			}
			return IncidentBundle{}, loadErr
		}
		return buildIncidentBundle(filter, plan, eventsFromSegment(segment), eventsFromSegment(segment), false, false, len(segment.Events), 0, preStats), nil
	}
	return buildIncidentBundle(filter, plan, serviceEvents, traceEvents, true, bytesRead == 0, recordsRead, bytesRead, preStats), nil
}

// opBaseline accumulates pre-incident exclusive latency per service:operation;
// the degradation ranking contrasts in-window behavior against it.
type opBaseline struct {
	SumExclusiveMS float64
	Count          int
}

// preWindowExclusiveStats aggregates exclusive latency per operation from
// incident anchors recorded before beforeNS. Anchors already carry
// precomputed self time, so the baseline stays index-only.
func (e *Engine) preWindowExclusiveStats(beforeNS int64) (map[string]opBaseline, error) {
	plan, err := e.Plan(QueryFilter{Kind: QueryAll, EndNS: beforeNS - 1})
	if err != nil {
		return nil, err
	}
	stats := map[string]opBaseline{}
	for _, entry := range plan.Selected {
		index, err := ReadBestIncidentIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return nil, err
		}
		for service, anchors := range index.ServiceSpans {
			for _, anchor := range anchors {
				if anchor.TsStartNS >= beforeNS {
					continue
				}
				key := service + ":" + anchor.OperationName
				item := stats[key]
				item.SumExclusiveMS += anchor.ExclusiveLatencyMS
				item.Count++
				stats[key] = item
			}
		}
	}
	return stats, nil
}

func (e *Engine) explainPartialEvents(plan QueryPlan, filter ExplainFilter) ([]EventAtom, []EventAtom, int, int64, error) {
	serviceAnchors, traceAnchors, logAnchors, err := e.incidentBundleAnchors(plan, filter)
	if err != nil || len(serviceAnchors) == 0 {
		return e.explainPartialEventsFromServiceOffsets(plan, filter)
	}
	serviceEvents := eventsFromIncidentAnchors(serviceAnchors)
	traceEvents := append(eventsFromIncidentAnchors(traceAnchors), eventsFromIncidentLogAnchors(logAnchors)...)
	return serviceEvents, traceEvents, len(traceEvents), 0, nil
}

func (e *Engine) incidentBundleAnchors(plan QueryPlan, filter ExplainFilter) ([]IncidentSpanAnchor, []IncidentSpanAnchor, []IncidentLogAnchor, error) {
	var anchors []IncidentSpanAnchor
	traceSpans := map[string][]IncidentSpanAnchor{}
	var logs []IncidentLogAnchor
	for _, entry := range plan.Selected {
		index, err := ReadBestIncidentIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return nil, nil, nil, err
		}
		for _, anchor := range index.ServiceSpans[filter.Service] {
			if !anchorInWindow(anchor, filter.StartNS, filter.EndNS) {
				continue
			}
			anchors = append(anchors, anchor)
		}
		for traceID, spans := range index.TraceSpans {
			traceSpans[traceID] = append(traceSpans[traceID], spans...)
		}
		logs = append(logs, index.ErrorLogs...)
	}
	sort.Slice(anchors, func(i, j int) bool {
		if anchors[i].LatencyMS == anchors[j].LatencyMS {
			return anchors[i].EventID < anchors[j].EventID
		}
		return anchors[i].LatencyMS > anchors[j].LatencyMS
	})
	selectedTraceIDs := traceIDsFromAnchors(slowestIncidentAnchors(anchors, filter.Limit))
	var selectedSpans []IncidentSpanAnchor
	for _, traceID := range sortedBoolKeys(selectedTraceIDs) {
		selectedSpans = append(selectedSpans, traceSpans[traceID]...)
	}
	selectedLogs := filterIncidentLogs(logs, selectedTraceIDs, filter.StartNS, filter.EndNS)
	return anchors, selectedSpans, selectedLogs, nil
}

func (e *Engine) explainPartialEventsFromServiceOffsets(plan QueryPlan, filter ExplainFilter) ([]EventAtom, []EventAtom, int, int64, error) {
	var serviceEvents []EventAtom
	for _, entry := range plan.Selected {
		dir := filepath.Join(e.Root, entry.Path)
		index, err := ReadBestCompactFileIndex(dir)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		events, err := ReadCompactServiceEvents(filepath.Join(dir, "compact_cros.bin"), index, filter.Service)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		serviceEvents = append(serviceEvents, events...)
	}
	serviceSpans := serviceSpansInWindow(serviceEvents, filter)
	latencies := make([]float64, 0, len(serviceSpans))
	for _, event := range serviceSpans {
		if latency, ok := eventLatencyMS(event); ok {
			latencies = append(latencies, latency)
		}
	}
	sort.Float64s(latencies)
	threshold := percentile(latencies, 0.95)
	slowSpans := slowestSpans(serviceSpans, filter.Limit, threshold)
	traceIDs := map[string]bool{}
	for _, span := range slowSpans {
		if span.TraceID != "" {
			traceIDs[span.TraceID] = true
		}
	}
	traceEvents, recordsRead, bytesRead, err := e.readTraceEventsForIDs(plan, traceIDs)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	return serviceEvents, traceEvents, len(serviceEvents) + recordsRead, bytesRead, nil
}

func (e *Engine) readTraceEventsForIDs(plan QueryPlan, traceIDs map[string]bool) ([]EventAtom, int, int64, error) {
	var traceEvents []EventAtom
	var bytesRead int64
	for _, entry := range plan.Selected {
		dir := filepath.Join(e.Root, entry.Path)
		index, err := ReadBestCompactFileIndex(dir)
		if err != nil {
			return nil, 0, 0, err
		}
		orderedTraceIDs := sortedBoolKeys(traceIDs)
		for _, traceID := range orderedTraceIDs {
			ordinals := index.ByTrace[traceID]
			if len(ordinals) == 0 {
				continue
			}
			bytesRead += CompactIndexBytesForOrdinals(index, ordinals)
			events, err := ReadCompactTraceByID(filepath.Join(dir, "compact_cros.bin"), index, traceID)
			if err != nil {
				return nil, 0, 0, err
			}
			traceEvents = append(traceEvents, events...)
		}
	}
	return traceEvents, len(traceEvents), bytesRead, nil
}

func buildIncidentBundle(filter ExplainFilter, plan QueryPlan, serviceEvents, traceEvents []EventAtom, partial bool, indexOnly bool, recordsRead int, bytesRead int64, preStats map[string]opBaseline) IncidentBundle {
	if len(traceEvents) == 0 {
		traceEvents = serviceEvents
	}
	serviceSpans := serviceSpansInWindow(serviceEvents, filter)
	latencies := make([]float64, 0, len(serviceSpans))
	for _, event := range serviceSpans {
		if latency, ok := eventLatencyMS(event); ok {
			latencies = append(latencies, latency)
		}
	}
	sort.Float64s(latencies)
	threshold := percentile(latencies, 0.95)
	slowSpans := slowestSpans(serviceSpans, filter.Limit, threshold)
	traceIDs := map[string]bool{}
	for _, span := range slowSpans {
		if span.TraceID != "" {
			traceIDs[span.TraceID] = true
		}
	}
	bundle := IncidentBundle{
		Service:          filter.Service,
		MetricName:       filter.MetricName,
		StartNS:          filter.StartNS,
		EndNS:            filter.EndNS,
		Plan:             plan,
		SlowThresholdMS:  round4(threshold),
		SlowTraces:       buildSlowTraces(slowSpans, traceEvents),
		RelatedLogs:      relatedLogs(traceEvents, traceIDs, filter.Limit*3),
		MetricSignals:    metricSignals(serviceEvents, filter, filter.Limit),
		CandidateCauses:  candidateCauses(traceEvents, traceIDs, filter.Limit, filter.Ranking, preStats),
		RecordsInspected: len(serviceEvents) + len(traceEvents),
		Partial:          partial,
		IndexOnly:        indexOnly,
		RecordsRead:      recordsRead,
		BytesRead:        bytesRead,
	}
	bundle.Evidence = explainEvidence(bundle)
	return bundle
}

func serviceSpansInWindow(events []EventAtom, filter ExplainFilter) []EventAtom {
	var out []EventAtom
	for _, event := range events {
		if event.SignalKind != SignalSpan {
			continue
		}
		if filter.Service != "" && event.ServiceName != filter.Service {
			continue
		}
		if !eventInWindow(event, filter.StartNS, filter.EndNS) {
			continue
		}
		if _, ok := eventLatencyMS(event); ok {
			out = append(out, event)
		}
	}
	return out
}

func slowestSpans(events []EventAtom, limit int, threshold float64) []EventAtom {
	out := append([]EventAtom(nil), events...)
	sort.Slice(out, func(i, j int) bool {
		left, _ := eventLatencyMS(out[i])
		right, _ := eventLatencyMS(out[j])
		if left == right {
			return out[i].EventID < out[j].EventID
		}
		return left > right
	})
	var filtered []EventAtom
	for _, event := range out {
		latency, _ := eventLatencyMS(event)
		if threshold == 0 || latency >= threshold || len(filtered) == 0 {
			filtered = append(filtered, event)
		}
		if len(filtered) >= limit {
			break
		}
	}
	return filtered
}

func buildSlowTraces(spans []EventAtom, events []EventAtom) []SlowTrace {
	byTrace := eventsByTrace(events)
	out := make([]SlowTrace, 0, len(spans))
	for _, span := range spans {
		latency, _ := eventLatencyMS(span)
		out = append(out, SlowTrace{
			TraceID:       span.TraceID,
			Service:       span.ServiceName,
			OperationName: span.OperationName,
			LatencyMS:     round4(latency),
			StatusCode:    span.StatusCode,
			EventID:       span.EventID,
			Path:          tracePath(byTrace[span.TraceID]),
		})
	}
	return out
}

func relatedLogs(events []EventAtom, traceIDs map[string]bool, limit int) []IncidentLog {
	var out []IncidentLog
	for _, event := range events {
		if event.SignalKind != SignalLog || !traceIDs[event.TraceID] {
			continue
		}
		severity := 0
		if event.Severity != nil {
			severity = *event.Severity
		}
		out = append(out, IncidentLog{
			TraceID:  event.TraceID,
			Service:  event.ServiceName,
			Severity: severity,
			Body:     event.Body,
			EventID:  event.EventID,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Severity == out[j].Severity {
			return out[i].EventID < out[j].EventID
		}
		return out[i].Severity > out[j].Severity
	})
	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

func metricSignals(events []EventAtom, filter ExplainFilter, limit int) []MetricSignal {
	var out []MetricSignal
	for _, event := range events {
		if event.SignalKind != SignalMetric && event.SignalKind != SignalHistogram {
			continue
		}
		if filter.Service != "" && event.ServiceName != filter.Service {
			continue
		}
		if filter.MetricName != "" && event.MetricName != filter.MetricName {
			continue
		}
		if !eventInWindow(event, filter.StartNS, filter.EndNS) || event.NumericValue == nil {
			continue
		}
		out = append(out, MetricSignal{
			Service:    event.ServiceName,
			MetricName: event.MetricName,
			Value:      *event.NumericValue,
			EventID:    event.EventID,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Value == out[j].Value {
			return out[i].EventID < out[j].EventID
		}
		return out[i].Value > out[j].Value
	})
	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

func candidateCauses(events []EventAtom, traceIDs map[string]bool, limit int, ranking string, preStats map[string]opBaseline) []CandidateCause {
	childLatency := map[string]float64{}
	for _, event := range events {
		if event.SignalKind != SignalSpan || !traceIDs[event.TraceID] || event.ParentSpanID == "" {
			continue
		}
		if latency, ok := eventLatencyMS(event); ok {
			childLatency[spanLatencyKey(event.TraceID, event.ParentSpanID)] += latency
		}
	}

	type agg struct {
		CandidateCause
		totalLatency   float64
		totalExclusive float64
	}
	byKey := map[string]*agg{}
	for _, event := range events {
		if event.SignalKind != SignalSpan || !traceIDs[event.TraceID] {
			continue
		}
		key := event.ServiceName + ":" + event.OperationName
		item := byKey[key]
		if item == nil {
			item = &agg{CandidateCause: CandidateCause{
				Key:           key,
				Service:       event.ServiceName,
				OperationName: event.OperationName,
			}}
			byKey[key] = item
		}
		item.Count++
		if event.StatusCode == "error" {
			item.ErrorCount++
		}
		if latency, ok := eventLatencyMS(event); ok {
			item.totalLatency += latency
			item.totalExclusive += exclusiveLatencyMS(event, latency, childLatency)
		}
	}
	out := make([]CandidateCause, 0, len(byKey))
	for _, item := range byKey {
		if item.Count > 0 {
			item.AvgLatencyMS = round4(item.totalLatency / float64(item.Count))
			item.ExclusiveAvgLatencyMS = round4(item.totalExclusive / float64(item.Count))
		}
		out = append(out, item.CandidateCause)
	}
	if ranking == "degradation" {
		for i := range out {
			pre := 1.0
			if base, ok := preStats[out[i].Key]; ok && base.Count > 0 {
				pre = max(base.SumExclusiveMS/float64(base.Count), 1.0)
			}
			errRate := float64(out[i].ErrorCount) / float64(max(1, out[i].Count))
			out[i].DegradationRatio = round4(out[i].ExclusiveAvgLatencyMS / pre * (1 + errRate))
		}
	}
	score := func(c CandidateCause) float64 {
		switch ranking {
		case "inclusive":
			return c.AvgLatencyMS * float64(max(1, c.Count+c.ErrorCount))
		case "degradation":
			return c.DegradationRatio
		default:
			return c.ExclusiveAvgLatencyMS * float64(max(1, c.Count+c.ErrorCount))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		leftScore := score(out[i])
		rightScore := score(out[j])
		if leftScore == rightScore {
			return out[i].Key < out[j].Key
		}
		return leftScore > rightScore
	})
	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

// exclusiveLatencyMS resolves a span's self time. Events materialized from
// incident anchors carry it precomputed in exclusive_latency_ms; events read
// from segments derive it from their direct children within the selection.
func exclusiveLatencyMS(event EventAtom, latency float64, childLatency map[string]float64) float64 {
	if precomputed, ok := floatAttr(event.Attrs, "exclusive_latency_ms"); ok {
		return precomputed
	}
	return max(0, latency-childLatency[spanLatencyKey(event.TraceID, event.SpanID)])
}

func explainEvidence(bundle IncidentBundle) []string {
	evidence := []string{
		fmt.Sprintf("planner scanned %d/%d segments", bundle.Plan.SegmentsScanned, bundle.Plan.SegmentsTotal),
		fmt.Sprintf("inspected %d incident/index records after pruning", bundle.RecordsInspected),
	}
	if len(bundle.SlowTraces) > 0 {
		evidence = append(evidence, fmt.Sprintf("selected %d traces above %.4fms %s threshold", len(bundle.SlowTraces), bundle.SlowThresholdMS, bundle.MetricName))
	}
	if len(bundle.RelatedLogs) > 0 {
		evidence = append(evidence, fmt.Sprintf("found %d logs sharing selected trace ids", len(bundle.RelatedLogs)))
	}
	if len(bundle.CandidateCauses) > 0 {
		top := bundle.CandidateCauses[0]
		evidence = append(evidence, fmt.Sprintf("top candidate path is %s with avg %.4fms across %d selected traces", top.Key, top.AvgLatencyMS, top.Count))
	}
	return evidence
}

func eventsByTrace(events []EventAtom) map[string][]EventAtom {
	out := map[string][]EventAtom{}
	for _, event := range events {
		if event.TraceID == "" {
			continue
		}
		out[event.TraceID] = append(out[event.TraceID], event)
	}
	for traceID := range out {
		sortEventsByTime(out[traceID])
	}
	return out
}

func tracePath(events []EventAtom) []string {
	var path []string
	for _, event := range events {
		if event.SignalKind != SignalSpan {
			continue
		}
		item := event.ServiceName
		if event.OperationName != "" {
			item += " " + event.OperationName
		}
		path = append(path, item)
	}
	return path
}

func eventInWindow(event EventAtom, startNS, endNS int64) bool {
	if startNS != 0 && event.TsStartNS < startNS {
		return false
	}
	if endNS != 0 && event.TsStartNS > endNS {
		return false
	}
	return true
}

func anchorInWindow(anchor IncidentSpanAnchor, startNS, endNS int64) bool {
	if startNS != 0 && anchor.TsStartNS < startNS {
		return false
	}
	if endNS != 0 && anchor.TsStartNS > endNS {
		return false
	}
	return true
}

func traceIDsFromAnchors(anchors []IncidentSpanAnchor) map[string]bool {
	traceIDs := map[string]bool{}
	for _, anchor := range anchors {
		if anchor.TraceID != "" {
			traceIDs[anchor.TraceID] = true
		}
	}
	return traceIDs
}

func slowestIncidentAnchors(anchors []IncidentSpanAnchor, limit int) []IncidentSpanAnchor {
	out := append([]IncidentSpanAnchor(nil), anchors...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].LatencyMS == out[j].LatencyMS {
			return out[i].EventID < out[j].EventID
		}
		return out[i].LatencyMS > out[j].LatencyMS
	})
	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

func eventsFromIncidentAnchors(anchors []IncidentSpanAnchor) []EventAtom {
	events := make([]EventAtom, 0, len(anchors))
	for _, anchor := range anchors {
		attrs := map[string]any{
			"latency_ms":           anchor.LatencyMS,
			"exclusive_latency_ms": anchor.ExclusiveLatencyMS,
		}
		events = append(events, EventAtom{
			EventID:       anchor.EventID,
			TsStartNS:     anchor.TsStartNS,
			SignalKind:    SignalSpan,
			ServiceName:   anchor.Service,
			TraceID:       anchor.TraceID,
			OperationName: anchor.OperationName,
			StatusCode:    anchor.StatusCode,
			Attrs:         attrs,
		})
	}
	return events
}

func eventsFromIncidentLogAnchors(anchors []IncidentLogAnchor) []EventAtom {
	events := make([]EventAtom, 0, len(anchors))
	for _, anchor := range anchors {
		severity := anchor.Severity
		events = append(events, EventAtom{
			EventID:     anchor.EventID,
			TsStartNS:   anchor.TsStartNS,
			SignalKind:  SignalLog,
			ServiceName: anchor.Service,
			TraceID:     anchor.TraceID,
			Severity:    &severity,
			Body:        anchor.Body,
		})
	}
	return events
}

func filterIncidentLogs(logs []IncidentLogAnchor, traceIDs map[string]bool, startNS, endNS int64) []IncidentLogAnchor {
	var out []IncidentLogAnchor
	for _, log := range logs {
		if !traceIDs[log.TraceID] {
			continue
		}
		if startNS != 0 && log.TsStartNS < startNS {
			continue
		}
		if endNS != 0 && log.TsStartNS > endNS {
			continue
		}
		out = append(out, log)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Severity == out[j].Severity {
			return out[i].EventID < out[j].EventID
		}
		return out[i].Severity > out[j].Severity
	})
	return out
}

func sortedBoolKeys(values map[string]bool) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
