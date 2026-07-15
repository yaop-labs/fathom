package fathom

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
)

type IncidentIndex struct {
	FormatVersion string                          `json:"format_version"`
	SegmentID     string                          `json:"segment_id"`
	ServiceSpans  map[string][]IncidentSpanAnchor `json:"service_spans,omitempty"`
	TraceSpans    map[string][]IncidentSpanAnchor `json:"trace_spans,omitempty"`
	ErrorLogs     []IncidentLogAnchor             `json:"error_logs,omitempty"`
}

type IncidentSpanAnchor struct {
	Ordinal       int     `json:"ordinal"`
	EventID       string  `json:"event_id"`
	TraceID       string  `json:"trace_id"`
	SpanID        string  `json:"span_id,omitempty"`
	ParentSpanID  string  `json:"parent_span_id,omitempty"`
	Service       string  `json:"service"`
	OperationName string  `json:"operation_name"`
	TsStartNS     int64   `json:"ts_start_ns"`
	TsEndNS       int64   `json:"ts_end_ns,omitempty"`
	LatencyMS     float64 `json:"latency_ms"`
	// ExclusiveLatencyMS is a segment-local diagnostic. Explain recomputes self
	// time from the union of child intervals across all selected trace anchors,
	// because traces may span ingest segments.
	ExclusiveLatencyMS float64 `json:"exclusive_latency_ms,omitempty"`
	StatusCode         string  `json:"status_code,omitempty"`
	IsError            bool    `json:"is_error,omitempty"`
}

type IncidentLogAnchor struct {
	Ordinal   int    `json:"ordinal"`
	EventID   string `json:"event_id"`
	TraceID   string `json:"trace_id,omitempty"`
	Service   string `json:"service"`
	TsStartNS int64  `json:"ts_start_ns"`
	Severity  int    `json:"severity_number,omitempty"`
	Body      string `json:"body,omitempty"`
}

func BuildIncidentIndex(segment Segment) IncidentIndex {
	index := IncidentIndex{
		FormatVersion: "cros-incident-index-v2",
		SegmentID:     segment.SegmentID,
		ServiceSpans:  map[string][]IncidentSpanAnchor{},
		TraceSpans:    map[string][]IncidentSpanAnchor{},
	}
	exclusiveLatency := exclusiveLatencyBySpan(eventsFromSegment(segment))
	for ordinal, retained := range segment.Events {
		event := retained.Event
		switch event.SignalKind {
		case SignalSpan:
			latency, ok := eventLatencyMS(event)
			if !ok || event.ServiceName == "" {
				continue
			}
			tsEndNS := event.TsStartNS + int64(latency*1_000_000)
			if event.TsEndNS != nil && *event.TsEndNS > event.TsStartNS {
				tsEndNS = *event.TsEndNS
			}
			exclusive := latency
			if value, ok := exclusiveLatency[eventSpanKey(event)]; ok {
				exclusive = value
			}
			anchor := IncidentSpanAnchor{
				Ordinal:            ordinal,
				EventID:            event.EventID,
				TraceID:            event.TraceID,
				SpanID:             event.SpanID,
				ParentSpanID:       event.ParentSpanID,
				Service:            event.ServiceName,
				OperationName:      event.OperationName,
				TsStartNS:          event.TsStartNS,
				TsEndNS:            tsEndNS,
				LatencyMS:          round4(latency),
				ExclusiveLatencyMS: round4(exclusive),
				StatusCode:         event.StatusCode,
				IsError:            event.StatusCode == "error",
			}
			index.ServiceSpans[event.ServiceName] = append(index.ServiceSpans[event.ServiceName], anchor)
			if event.TraceID != "" {
				index.TraceSpans[event.TraceID] = append(index.TraceSpans[event.TraceID], anchor)
			}
		case SignalLog:
			if !isErrorDebugEvent(event) {
				continue
			}
			severity := 0
			if event.Severity != nil {
				severity = *event.Severity
			}
			index.ErrorLogs = append(index.ErrorLogs, IncidentLogAnchor{
				Ordinal:   ordinal,
				EventID:   event.EventID,
				TraceID:   event.TraceID,
				Service:   event.ServiceName,
				TsStartNS: event.TsStartNS,
				Severity:  severity,
				Body:      event.Body,
			})
		}
	}
	for service := range index.ServiceSpans {
		sort.Slice(index.ServiceSpans[service], func(i, j int) bool {
			left := index.ServiceSpans[service][i]
			right := index.ServiceSpans[service][j]
			if left.LatencyMS == right.LatencyMS {
				return left.EventID < right.EventID
			}
			return left.LatencyMS > right.LatencyMS
		})
	}
	for traceID := range index.TraceSpans {
		sort.Slice(index.TraceSpans[traceID], func(i, j int) bool {
			left := index.TraceSpans[traceID][i]
			right := index.TraceSpans[traceID][j]
			if left.TsStartNS == right.TsStartNS {
				return left.EventID < right.EventID
			}
			return left.TsStartNS < right.TsStartNS
		})
	}
	sort.Slice(index.ErrorLogs, func(i, j int) bool {
		left := index.ErrorLogs[i]
		right := index.ErrorLogs[j]
		if left.TsStartNS == right.TsStartNS {
			return left.EventID < right.EventID
		}
		return left.TsStartNS < right.TsStartNS
	})
	return index
}

func spanLatencyKey(traceID, spanID string) string {
	return traceID + "\x1f" + spanID
}

func eventSpanKey(event EventAtom) string {
	if event.TraceID != "" && event.SpanID != "" {
		return spanLatencyKey(event.TraceID, event.SpanID)
	}
	return "event\x1f" + event.EventID
}

func WriteIncidentIndex(index IncidentIndex, dir string) error {
	data, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(filepath.Join(dir, "incident_index.json"), data, 0o644)
}

func ReadIncidentIndex(dir string) (IncidentIndex, error) {
	data, err := os.ReadFile(filepath.Join(dir, "incident_index.json"))
	if err != nil {
		return IncidentIndex{}, err
	}
	var index IncidentIndex
	if err := json.Unmarshal(data, &index); err != nil {
		return IncidentIndex{}, err
	}
	return index, nil
}
