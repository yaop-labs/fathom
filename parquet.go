package fathom

import (
	"encoding/json"
	"os"

	"github.com/parquet-go/parquet-go"
)

type FlatParquetEvent struct {
	EventID        string  `parquet:"event_id"`
	TsStartNS      int64   `parquet:"ts_start_ns"`
	TsEndNS        int64   `parquet:"ts_end_ns"`
	SignalKind     string  `parquet:"signal_kind,dict"`
	ServiceName    string  `parquet:"service_name,dict"`
	TraceID        string  `parquet:"trace_id,dict"`
	SpanID         string  `parquet:"span_id"`
	ParentSpanID   string  `parquet:"parent_span_id"`
	OperationName  string  `parquet:"operation_name,dict"`
	StatusCode     string  `parquet:"status_code,dict"`
	Severity       int32   `parquet:"severity_number"`
	MetricName     string  `parquet:"metric_name,dict"`
	NumericValue   float64 `parquet:"numeric_value"`
	Body           string  `parquet:"body"`
	AttrsJSON      string  `parquet:"attrs_json"`
	RetentionClass string  `parquet:"retention_class,dict"`
	SurpriseScore  float64 `parquet:"surprise_score"`
}

func WriteFlatParquet(segment Segment, path string) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := parquet.NewGenericWriter[FlatParquetEvent](file)
	if _, err := writer.Write(flatParquetEvents(segment)); err != nil {
		_ = writer.Close()
		return err
	}
	return writer.Close()
}

func flatParquetEvents(segment Segment) []FlatParquetEvent {
	rows := make([]FlatParquetEvent, 0, len(segment.Events))
	for _, retained := range segment.Events {
		event := retained.Event
		tsEnd := int64(0)
		if event.TsEndNS != nil {
			tsEnd = *event.TsEndNS
		}
		severity := int32(0)
		if event.Severity != nil {
			severity = int32(*event.Severity)
		}
		numeric := 0.0
		if event.NumericValue != nil {
			numeric = *event.NumericValue
		}
		attrs, _ := json.Marshal(event.Attrs)
		rows = append(rows, FlatParquetEvent{
			EventID:        event.EventID,
			TsStartNS:      event.TsStartNS,
			TsEndNS:        tsEnd,
			SignalKind:     string(event.SignalKind),
			ServiceName:    event.ServiceName,
			TraceID:        event.TraceID,
			SpanID:         event.SpanID,
			ParentSpanID:   event.ParentSpanID,
			OperationName:  event.OperationName,
			StatusCode:     event.StatusCode,
			Severity:       severity,
			MetricName:     event.MetricName,
			NumericValue:   numeric,
			Body:           event.Body,
			AttrsJSON:      string(attrs),
			RetentionClass: string(retained.Retention),
			SurpriseScore:  retained.SurpriseScore,
		})
	}
	return rows
}
