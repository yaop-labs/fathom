package fathom

type ExplainRecallReport struct {
	Filter               ExplainFilter `json:"filter"`
	SlowTraceRecall      float64       `json:"slow_trace_recall"`
	RelatedLogRecall     float64       `json:"related_log_recall"`
	CandidateCauseRecall float64       `json:"candidate_cause_recall"`
	TopCandidateMatch    bool          `json:"top_candidate_match"`
	IndexedRecordsRead   int           `json:"indexed_records_read"`
	IndexedBytesRead     int64         `json:"indexed_bytes_read"`
	FullRecordsRead      int           `json:"full_records_read"`
	IndexedIndexOnly     bool          `json:"indexed_index_only"`
}

func (e *Engine) ExplainRecall(filter ExplainFilter) (ExplainRecallReport, error) {
	indexed, err := e.Explain(filter)
	if err != nil {
		return ExplainRecallReport{}, err
	}
	if filter.Service == "" {
		filter.Service = indexed.Service
	}
	if filter.MetricName == "" {
		filter.MetricName = indexed.MetricName
	}
	if filter.Limit <= 0 {
		filter.Limit = len(indexed.SlowTraces)
	}
	queryFilter := QueryFilter{
		Kind:    QueryAll,
		Service: filter.Service,
		StartNS: filter.StartNS,
		EndNS:   filter.EndNS,
	}
	segment, plan, err := e.MergedPlannedSegment(queryFilter)
	if err != nil {
		return ExplainRecallReport{}, err
	}
	fullEvents := eventsFromSegment(segment)
	full := buildIncidentBundle(filter, plan, fullEvents, fullEvents, false, false, len(fullEvents), 0, nil)
	return ExplainRecallReport{
		Filter:               filter,
		SlowTraceRecall:      recallStrings(slowTraceIDs(indexed.SlowTraces), slowTraceIDs(full.SlowTraces)),
		RelatedLogRecall:     recallStrings(logEventIDs(indexed.RelatedLogs), logEventIDs(full.RelatedLogs)),
		CandidateCauseRecall: recallStrings(candidateKeys(indexed.CandidateCauses), candidateKeys(full.CandidateCauses)),
		TopCandidateMatch:    topCandidateKey(indexed.CandidateCauses) == topCandidateKey(full.CandidateCauses),
		IndexedRecordsRead:   indexed.RecordsRead,
		IndexedBytesRead:     indexed.BytesRead,
		FullRecordsRead:      len(fullEvents),
		IndexedIndexOnly:     indexed.IndexOnly,
	}, nil
}

func slowTraceIDs(values []SlowTrace) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, value.TraceID)
	}
	return out
}

func logEventIDs(values []IncidentLog) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, value.EventID)
	}
	return out
}

func candidateKeys(values []CandidateCause) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, value.Key)
	}
	return out
}

func topCandidateKey(values []CandidateCause) string {
	if len(values) == 0 {
		return ""
	}
	return values[0].Key
}

func recallStrings(indexed, full []string) float64 {
	fullSet := map[string]bool{}
	for _, value := range full {
		if value != "" {
			fullSet[value] = true
		}
	}
	if len(fullSet) == 0 {
		return 1
	}
	indexedSet := map[string]bool{}
	for _, value := range indexed {
		if value != "" {
			indexedSet[value] = true
		}
	}
	hits := 0
	for value := range fullSet {
		if indexedSet[value] {
			hits++
		}
	}
	return round4(float64(hits) / float64(len(fullSet)))
}
