package fathom

import (
	"regexp"
	"sort"
)

var (
	uuidLikePattern = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	numberPattern   = regexp.MustCompile(`\b\d+\b`)
)

type QueryResults struct {
	TraceByID           []EventAtom        `json:"trace_by_id,omitempty"`
	P99LatencyByService map[string]float64 `json:"p99_latency_by_service,omitempty"`
	TopErrors           []ErrorCount       `json:"top_errors,omitempty"`
	CausalNeighborhood  []CausalEdge       `json:"causal_neighborhood,omitempty"`
}

type ErrorCount struct {
	Key   string `json:"key"`
	Count int    `json:"count"`
}

func RunQueries(segment Segment) QueryResults {
	traceID := firstTraceID(segment)
	anchor := firstRawOrResidualEventID(segment)
	return QueryResults{
		TraceByID:           TraceByID(segment, traceID),
		P99LatencyByService: P99LatencyByService(segment),
		TopErrors:           TopErrors(segment, 5),
		CausalNeighborhood:  CausalNeighborhood(segment, anchor, 2),
	}
}

func RunFilteredQueries(segment Segment, filter QueryFilter) QueryResults {
	switch filter.Kind {
	case QueryTraceID:
		return QueryResults{TraceByID: TraceByID(segment, filter.TraceID)}
	case QueryServiceP99:
		return QueryResults{P99LatencyByService: filterP99Service(P99LatencyByService(segment), filter.Service)}
	case QueryTopErrors:
		return QueryResults{TopErrors: TopErrors(segment, 5)}
	default:
		results := RunQueries(segment)
		if filter.TraceID != "" {
			results.TraceByID = TraceByID(segment, filter.TraceID)
		}
		if filter.Service != "" {
			results.P99LatencyByService = filterP99Service(results.P99LatencyByService, filter.Service)
		}
		return results
	}
}

func TraceByID(segment Segment, traceID string) []EventAtom {
	var out []EventAtom
	for _, retained := range segment.Events {
		if retained.Event.TraceID == traceID {
			out = append(out, retained.Event)
		}
	}
	return sortEventsByTime(out)
}

func filterP99Service(values map[string]float64, service string) map[string]float64 {
	out := map[string]float64{}
	if value, ok := values[service]; ok {
		out[service] = value
	}
	return out
}

func sortEventsByTime(events []EventAtom) []EventAtom {
	sort.Slice(events, func(i, j int) bool {
		if events[i].TsStartNS == events[j].TsStartNS {
			return events[i].EventID < events[j].EventID
		}
		return events[i].TsStartNS < events[j].TsStartNS
	})
	return events
}

func P99LatencyByService(segment Segment) map[string]float64 {
	latencies := map[string][]float64{}
	for _, retained := range segment.Events {
		if retained.Event.SignalKind != SignalSpan {
			continue
		}
		latency, ok := floatAttr(retained.Event.Attrs, "latency_ms")
		if ok {
			latencies[retained.Event.ServiceName] = append(latencies[retained.Event.ServiceName], latency)
		}
	}
	out := map[string]float64{}
	for service, values := range latencies {
		sort.Float64s(values)
		out[service] = round4(percentile(values, 0.99))
	}
	return out
}

func TopErrors(segment Segment, limit int) []ErrorCount {
	counts := map[string]int{}
	for _, retained := range segment.Events {
		event := retained.Event
		if event.StatusCode == "error" {
			counts[event.ServiceName+":"+event.OperationName]++
		}
		if event.Severity != nil && *event.Severity >= 17 && event.Body != "" {
			counts[event.ServiceName+":"+NormalizeErrorBody(event.Body)]++
		}
	}
	out := make([]ErrorCount, 0, len(counts))
	for key, count := range counts {
		out = append(out, ErrorCount{Key: key, Count: count})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count == out[j].Count {
			return out[i].Key < out[j].Key
		}
		return out[i].Count > out[j].Count
	})
	if limit > 0 && len(out) > limit {
		return out[:limit]
	}
	return out
}

func NormalizeErrorBody(body string) string {
	body = uuidLikePattern.ReplaceAllString(body, "<uuid>")
	body = numberPattern.ReplaceAllString(body, "<num>")
	return body
}

func CausalNeighborhood(segment Segment, eventID string, depth int) []CausalEdge {
	if eventID == "" || depth <= 0 {
		return nil
	}
	frontier := map[string]bool{eventID: true}
	seenNodes := map[string]bool{eventID: true}
	seenEdges := map[string]bool{}
	var out []CausalEdge
	for range depth {
		next := map[string]bool{}
		for _, edge := range segment.Edges {
			if !frontier[edge.SrcEventID] && !frontier[edge.DstEventID] {
				continue
			}
			key := edge.SrcEventID + "\x1f" + edge.DstEventID + "\x1f" + string(edge.EdgeType)
			if !seenEdges[key] {
				out = append(out, edge)
				seenEdges[key] = true
			}
			if !seenNodes[edge.SrcEventID] {
				next[edge.SrcEventID] = true
				seenNodes[edge.SrcEventID] = true
			}
			if !seenNodes[edge.DstEventID] {
				next[edge.DstEventID] = true
				seenNodes[edge.DstEventID] = true
			}
		}
		frontier = next
	}
	return out
}

func percentile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	if len(values) == 1 {
		return values[0]
	}
	pos := q * float64(len(values)-1)
	lo := int(pos)
	hi := lo + 1
	if hi >= len(values) {
		return values[len(values)-1]
	}
	frac := pos - float64(lo)
	return values[lo]*(1-frac) + values[hi]*frac
}

func firstTraceID(segment Segment) string {
	for _, retained := range segment.Events {
		if retained.Event.TraceID != "" {
			return retained.Event.TraceID
		}
	}
	return ""
}

func firstRawOrResidualEventID(segment Segment) string {
	for _, retained := range segment.Events {
		if retained.Retention == RetainRawEpisode || retained.Retention == RetainResidual {
			return retained.Event.EventID
		}
	}
	if len(segment.Events) > 0 {
		return segment.Events[0].Event.EventID
	}
	return ""
}
