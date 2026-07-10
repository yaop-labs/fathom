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
	Service       string  `json:"service"`
	OperationName string  `json:"operation_name"`
	TsStartNS     int64   `json:"ts_start_ns"`
	LatencyMS     float64 `json:"latency_ms"`
	// ExclusiveLatencyMS is the span's self time: latency minus the summed
	// latency of its direct children. Precomputed at index build so the
	// index-only explain path can rank causes without reading events.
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
		FormatVersion: "cros-incident-index-v1",
		SegmentID:     segment.SegmentID,
		ServiceSpans:  map[string][]IncidentSpanAnchor{},
		TraceSpans:    map[string][]IncidentSpanAnchor{},
	}
	childLatency := childLatencyBySpan(segment)
	for ordinal, retained := range segment.Events {
		event := retained.Event
		switch event.SignalKind {
		case SignalSpan:
			latency, ok := eventLatencyMS(event)
			if !ok || event.ServiceName == "" {
				continue
			}
			anchor := IncidentSpanAnchor{
				Ordinal:            ordinal,
				EventID:            event.EventID,
				TraceID:            event.TraceID,
				Service:            event.ServiceName,
				OperationName:      event.OperationName,
				TsStartNS:          event.TsStartNS,
				LatencyMS:          round4(latency),
				ExclusiveLatencyMS: round4(max(0, latency-childLatency[spanLatencyKey(event.TraceID, event.SpanID)])),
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

// childLatencyBySpan sums direct-children latency per (trace, span), the
// subtrahend of a span's self time.
func childLatencyBySpan(segment Segment) map[string]float64 {
	out := map[string]float64{}
	for _, retained := range segment.Events {
		event := retained.Event
		if event.SignalKind != SignalSpan || event.ParentSpanID == "" || event.TraceID == "" {
			continue
		}
		if latency, ok := eventLatencyMS(event); ok {
			out[spanLatencyKey(event.TraceID, event.ParentSpanID)] += latency
		}
	}
	return out
}

func spanLatencyKey(traceID, spanID string) string {
	return traceID + "\x1f" + spanID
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
