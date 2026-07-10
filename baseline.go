package fathom

import (
	"encoding/json"
	"os"
)

type FlatEvent struct {
	EventID        string         `json:"event_id"`
	TsStartNS      int64          `json:"ts_start_ns"`
	TsEndNS        *int64         `json:"ts_end_ns,omitempty"`
	SignalKind     SignalKind     `json:"signal_kind"`
	ServiceName    string         `json:"service_name"`
	TraceID        string         `json:"trace_id,omitempty"`
	SpanID         string         `json:"span_id,omitempty"`
	ParentSpanID   string         `json:"parent_span_id,omitempty"`
	OperationName  string         `json:"operation_name,omitempty"`
	StatusCode     string         `json:"status_code,omitempty"`
	Severity       *int           `json:"severity_number,omitempty"`
	MetricName     string         `json:"metric_name,omitempty"`
	NumericValue   *float64       `json:"numeric_value,omitempty"`
	Body           string         `json:"body,omitempty"`
	Attrs          map[string]any `json:"attrs,omitempty"`
	RetentionClass RetentionClass `json:"retention_class,omitempty"`
	SurpriseScore  float64        `json:"surprise_score,omitempty"`
}

type SizeComparison struct {
	FlatBytes          int64   `json:"flat_bytes"`
	FlatParquetBytes   int64   `json:"flat_parquet_bytes,omitempty"`
	CompactCROSBytes   int64   `json:"compact_cros_bytes,omitempty"`
	SegmentBytes       int64   `json:"segment_bytes"`
	Ratio              float64 `json:"ratio_segment_over_flat"`
	ParquetRatio       float64 `json:"ratio_parquet_over_flat,omitempty"`
	CompactCROSRatio   float64 `json:"ratio_compact_cros_over_flat,omitempty"`
	CompactOverParquet float64 `json:"ratio_compact_cros_over_parquet,omitempty"`
}

func FlatBaseline(segment Segment) []FlatEvent {
	out := make([]FlatEvent, 0, len(segment.Events))
	for _, retained := range segment.Events {
		event := retained.Event
		out = append(out, FlatEvent{
			EventID:        event.EventID,
			TsStartNS:      event.TsStartNS,
			TsEndNS:        event.TsEndNS,
			SignalKind:     event.SignalKind,
			ServiceName:    event.ServiceName,
			TraceID:        event.TraceID,
			SpanID:         event.SpanID,
			ParentSpanID:   event.ParentSpanID,
			OperationName:  event.OperationName,
			StatusCode:     event.StatusCode,
			Severity:       event.Severity,
			MetricName:     event.MetricName,
			NumericValue:   event.NumericValue,
			Body:           event.Body,
			Attrs:          event.Attrs,
			RetentionClass: retained.Retention,
			SurpriseScore:  retained.SurpriseScore,
		})
	}
	return out
}

func WithParquetSize(comparison SizeComparison, parquetBytes int64) SizeComparison {
	comparison.FlatParquetBytes = parquetBytes
	if comparison.FlatBytes > 0 {
		comparison.ParquetRatio = round4(float64(parquetBytes) / float64(comparison.FlatBytes))
	}
	return comparison
}

func WithCompactCROSSize(comparison SizeComparison, compactBytes int64) SizeComparison {
	comparison.CompactCROSBytes = compactBytes
	if comparison.FlatBytes > 0 {
		comparison.CompactCROSRatio = round4(float64(compactBytes) / float64(comparison.FlatBytes))
	}
	if comparison.FlatParquetBytes > 0 {
		comparison.CompactOverParquet = round4(float64(compactBytes) / float64(comparison.FlatParquetBytes))
	}
	return comparison
}

func JSONSize(payload any) (int64, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	return int64(len(data)), nil
}

func CompareSizes(segment Segment) (SizeComparison, error) {
	flatBytes, err := JSONSize(FlatBaseline(segment))
	if err != nil {
		return SizeComparison{}, err
	}
	segmentBytes, err := JSONSize(segment)
	if err != nil {
		return SizeComparison{}, err
	}
	ratio := 0.0
	if flatBytes > 0 {
		ratio = float64(segmentBytes) / float64(flatBytes)
	}
	return SizeComparison{FlatBytes: flatBytes, SegmentBytes: segmentBytes, Ratio: round4(ratio)}, nil
}

func FileSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
