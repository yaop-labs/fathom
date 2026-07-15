package fathom

import "reflect"

type QueryParityReport struct {
	TraceByIDEqual           bool `json:"trace_by_id_equal"`
	P99LatencyByServiceEqual bool `json:"p99_latency_by_service_equal"`
	TopErrorsEqual           bool `json:"top_errors_equal"`
	AllExact                 bool `json:"all_exact"`
}

func QueryParity(segment Segment) QueryParityReport {
	return QueryParityBetween(segment, segmentFromFlatRows(FlatBaseline(segment)))
}

func QueryParityBetween(left, right Segment) QueryParityReport {
	traceID := firstTraceID(left)
	if traceID == "" {
		traceID = firstTraceID(right)
	}
	crosTrace := TraceByID(left, traceID)
	flatTrace := TraceByID(right, traceID)
	crosP99 := P99LatencyByService(left)
	flatP99 := P99LatencyByService(right)
	crosErrors := TopErrors(left, 5)
	flatErrors := TopErrors(right, 5)
	report := QueryParityReport{
		TraceByIDEqual:           reflect.DeepEqual(crosTrace, flatTrace),
		P99LatencyByServiceEqual: reflect.DeepEqual(crosP99, flatP99),
		TopErrorsEqual:           reflect.DeepEqual(crosErrors, flatErrors),
	}
	report.AllExact = report.TraceByIDEqual && report.P99LatencyByServiceEqual && report.TopErrorsEqual
	return report
}

func traceByIDFlat(rows []FlatEvent, traceID string) []EventAtom {
	events := make([]EventAtom, 0, len(rows))
	for _, row := range rows {
		if row.TraceID == traceID {
			events = append(events, flatToEvent(row))
		}
	}
	return sortEventsByTime(events)
}

func p99LatencyByServiceFlat(rows []FlatEvent) map[string]float64 {
	segment := segmentFromFlatRows(rows)
	return P99LatencyByService(segment)
}

func topErrorsFlat(rows []FlatEvent, limit int) []ErrorCount {
	return TopErrors(segmentFromFlatRows(rows), limit)
}

func segmentFromFlatRows(rows []FlatEvent) Segment {
	events := make([]RetainedEvent, 0, len(rows))
	for _, row := range rows {
		events = append(events, RetainedEvent{
			Event:         flatToEvent(row),
			Retention:     row.RetentionClass,
			SurpriseScore: row.SurpriseScore,
		})
	}
	return Segment{Events: events}
}

func flatToEvent(row FlatEvent) EventAtom {
	return EventAtom{
		EventID:       row.EventID,
		TsStartNS:     row.TsStartNS,
		TsEndNS:       row.TsEndNS,
		SignalKind:    row.SignalKind,
		ServiceName:   row.ServiceName,
		Attrs:         row.Attrs,
		TraceID:       row.TraceID,
		SpanID:        row.SpanID,
		ParentSpanID:  row.ParentSpanID,
		OperationName: row.OperationName,
		StatusCode:    row.StatusCode,
		Severity:      row.Severity,
		MetricName:    row.MetricName,
		NumericValue:  row.NumericValue,
		Body:          row.Body,
	}
}
