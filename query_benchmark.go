package fathom

import "time"

type QueryBenchmarkReport struct {
	Runs []QueryBenchmarkRun `json:"runs"`
}

type QueryBenchmarkRun struct {
	Name            string      `json:"name"`
	Filter          QueryFilter `json:"filter"`
	SegmentsTotal   int         `json:"segments_total"`
	SegmentsScanned int         `json:"segments_scanned"`
	SegmentsSkipped int         `json:"segments_skipped"`
	Partial         bool        `json:"partial"`
	RecordsRead     int         `json:"records_read"`
	BytesRead       int64       `json:"bytes_read"`
	ElapsedMicros   int64       `json:"elapsed_micros"`
	ResultCount     int         `json:"result_count"`
}

func (e *Engine) BenchmarkQueries() (QueryBenchmarkReport, error) {
	segment, err := e.MergedSegment()
	if err != nil {
		return QueryBenchmarkReport{}, err
	}
	traceID := firstTraceID(segment)
	service := firstService(segment)
	filters := []QueryBenchmarkRun{
		{Name: "trace_by_id", Filter: QueryFilter{Kind: QueryTraceID, TraceID: traceID}},
		{Name: "p99_by_service", Filter: QueryFilter{Kind: QueryServiceP99, Service: service}},
		{Name: "top_errors", Filter: QueryFilter{Kind: QueryTopErrors, ErrorsOnly: true}},
	}
	report := QueryBenchmarkReport{}
	for _, run := range filters {
		start := time.Now()
		result, err := e.QueriesWithPlan(run.Filter)
		if err != nil {
			return QueryBenchmarkReport{}, err
		}
		run.ElapsedMicros = time.Since(start).Microseconds()
		run.SegmentsTotal = result.Plan.SegmentsTotal
		run.SegmentsScanned = result.Plan.SegmentsScanned
		run.SegmentsSkipped = result.Plan.SegmentsSkipped
		run.Partial = result.Partial
		run.RecordsRead = result.RecordsRead
		run.BytesRead = result.BytesRead
		run.ResultCount = queryResultCount(result.Results)
		report.Runs = append(report.Runs, run)
	}
	return report, nil
}

func firstService(segment Segment) string {
	for _, retained := range segment.Events {
		if retained.Event.ServiceName != "" {
			return retained.Event.ServiceName
		}
	}
	return ""
}

func queryResultCount(results QueryResults) int {
	if len(results.TraceByID) > 0 {
		return len(results.TraceByID)
	}
	if len(results.P99LatencyByService) > 0 {
		return len(results.P99LatencyByService)
	}
	if len(results.TopErrors) > 0 {
		return len(results.TopErrors)
	}
	return len(results.CausalNeighborhood)
}
