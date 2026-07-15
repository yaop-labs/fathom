package fathom

type ExternalLogCorpusGate struct {
	Stats        EngineStats          `json:"stats"`
	Query        PlannedQueryResults  `json:"query"`
	Criteria     []ReadinessCriterion `json:"criteria"`
	ReadyForLogs bool                 `json:"ready_for_logs"`
}

func (e *Engine) ExternalLogGate() (ExternalLogCorpusGate, error) {
	stats, err := e.Stats()
	if err != nil {
		return ExternalLogCorpusGate{}, err
	}
	query, err := e.QueriesWithPlan(QueryFilter{Kind: QueryTopErrors, ErrorsOnly: true})
	if err != nil {
		return ExternalLogCorpusGate{}, err
	}
	criteria := []ReadinessCriterion{
		{
			Name:   "has_log_corpus",
			Passed: stats.EventCount > 0,
			Detail: "store contains imported log events",
		},
		{
			Name:   "top_errors_partial",
			Passed: query.Partial && query.RecordsRead > 0 && query.RecordsRead < stats.EventCount,
			Detail: "top error query uses error ordinals instead of scanning every log event",
		},
		{
			Name:   "top_errors_non_empty",
			Passed: len(query.Results.TopErrors) > 0,
			Detail: "external log corpus produces queryable error/debug groups",
		},
	}
	ready := true
	for _, criterion := range criteria {
		if !criterion.Passed {
			ready = false
			break
		}
	}
	return ExternalLogCorpusGate{Stats: stats, Query: query, Criteria: criteria, ReadyForLogs: ready}, nil
}
