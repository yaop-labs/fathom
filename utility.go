package fathom

type UtilityReport struct {
	TotalEvents               int     `json:"total_events"`
	PreservedEvents           int     `json:"preserved_events"`
	EventIDRecall             float64 `json:"event_id_recall"`
	TraceIDCoverage           float64 `json:"trace_id_coverage"`
	ErrorDebugRetentionRecall float64 `json:"error_debug_retention_recall"`
	ErrorDebugEvents          int     `json:"error_debug_events"`
	ErrorDebugRetained        int     `json:"error_debug_retained"`
}

func EvaluateUtility(original []EventAtom, segment Segment) UtilityReport {
	preserved := map[string]RetainedEvent{}
	for _, retained := range segment.Events {
		preserved[retained.Event.EventID] = retained
	}

	traceIDs := map[string]bool{}
	preservedTraceIDs := map[string]bool{}
	errorDebugEvents := 0
	errorDebugRetained := 0
	for _, event := range original {
		if event.TraceID != "" {
			traceIDs[event.TraceID] = true
		}
		retained, ok := preserved[event.EventID]
		if ok && event.TraceID != "" {
			preservedTraceIDs[event.TraceID] = true
		}
		if isErrorDebugEvent(event) {
			errorDebugEvents++
			if ok && (retained.Retention == RetainRawEpisode || retained.Retention == RetainResidual) {
				errorDebugRetained++
			}
		}
	}

	return UtilityReport{
		TotalEvents:               len(original),
		PreservedEvents:           len(preserved),
		EventIDRecall:             ratio(len(preserved), len(original)),
		TraceIDCoverage:           ratio(len(preservedTraceIDs), len(traceIDs)),
		ErrorDebugRetentionRecall: ratio(errorDebugRetained, errorDebugEvents),
		ErrorDebugEvents:          errorDebugEvents,
		ErrorDebugRetained:        errorDebugRetained,
	}
}

func isErrorDebugEvent(event EventAtom) bool {
	if event.StatusCode == "error" {
		return true
	}
	return event.Severity != nil && *event.Severity >= 17
}

func ratio(num, den int) float64 {
	if den == 0 {
		return 1
	}
	return round4(float64(num) / float64(den))
}
