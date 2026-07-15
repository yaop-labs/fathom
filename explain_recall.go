package fathom

import "path/filepath"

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
	filter, preStats, err := e.prepareExplain(filter)
	if err != nil {
		return ExplainRecallReport{}, err
	}
	indexed, err := e.explainWithBaseline(filter, preStats)
	if err != nil {
		return ExplainRecallReport{}, err
	}
	if filter.Service == "" {
		filter.Service = indexed.Service
	}
	if filter.MetricName == "" {
		filter.MetricName = indexed.MetricName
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
	traceEvents, err := e.fullTraceEvents(slowTraceIDSet(indexed.SlowTraces))
	if err != nil {
		return ExplainRecallReport{}, err
	}
	fullTraceEvents := mergeUniqueEvents(fullEvents, traceEvents)
	full := buildIncidentBundle(filter, plan, fullEvents, fullTraceEvents, false, false, len(fullTraceEvents), 0, preStats)
	return ExplainRecallReport{
		Filter:               filter,
		SlowTraceRecall:      recallStrings(slowTraceIDs(indexed.SlowTraces), slowTraceIDs(full.SlowTraces)),
		RelatedLogRecall:     recallStrings(logEventIDs(indexed.RelatedLogs), logEventIDs(full.RelatedLogs)),
		CandidateCauseRecall: recallStrings(candidateKeys(indexed.CandidateCauses), candidateKeys(full.CandidateCauses)),
		TopCandidateMatch:    topCandidateKey(indexed.CandidateCauses) == topCandidateKey(full.CandidateCauses),
		IndexedRecordsRead:   indexed.RecordsRead,
		IndexedBytesRead:     indexed.BytesRead,
		FullRecordsRead:      len(fullTraceEvents),
		IndexedIndexOnly:     indexed.IndexOnly,
	}, nil
}

func mergeUniqueEvents(groups ...[]EventAtom) []EventAtom {
	seen := map[string]bool{}
	var out []EventAtom
	for _, events := range groups {
		for _, event := range events {
			key := event.EventID
			if key == "" {
				key = eventSpanKey(event)
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, event)
		}
	}
	return out
}

func (e *Engine) fullTraceEvents(traceIDs map[string]bool) ([]EventAtom, error) {
	if len(traceIDs) == 0 {
		return nil, nil
	}
	catalog, err := e.LoadCatalog()
	if err != nil {
		return nil, err
	}
	var out []EventAtom
	for _, entry := range catalog.Segments {
		dir := filepath.Join(e.Root, entry.Path)
		index, err := ReadBestSegmentIndex(dir)
		if err != nil {
			return nil, err
		}
		if !containsAnySorted(index.TraceIDs, traceIDs) {
			continue
		}
		segment, err := e.LoadSegment(entry)
		if err != nil {
			return nil, err
		}
		for _, retained := range segment.Events {
			if traceIDs[retained.Event.TraceID] {
				out = append(out, retained.Event)
			}
		}
	}
	return out, nil
}

func slowTraceIDSet(values []SlowTrace) map[string]bool {
	out := map[string]bool{}
	for _, value := range values {
		if value.TraceID != "" {
			out[value.TraceID] = true
		}
	}
	return out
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
