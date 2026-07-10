package fathom

type ReadinessReport struct {
	Stats           EngineStats          `json:"stats"`
	Benchmark       QueryBenchmarkReport `json:"benchmark"`
	ExplainRecall   ExplainRecallReport  `json:"explain_recall"`
	Criteria        []ReadinessCriterion `json:"criteria"`
	ReadyForProject bool                 `json:"ready_for_project"`
}

type ReadinessCriterion struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

func (e *Engine) Readiness(filter ExplainFilter) (ReadinessReport, error) {
	stats, err := e.Stats()
	if err != nil {
		return ReadinessReport{}, err
	}
	benchmark, err := e.BenchmarkQueries()
	if err != nil {
		return ReadinessReport{}, err
	}
	recall, err := e.ExplainRecall(filter)
	if err != nil {
		return ReadinessReport{}, err
	}
	criteria := []ReadinessCriterion{
		{
			Name:   "has_segments",
			Passed: stats.SegmentCount > 0 && stats.EventCount > 0,
			Detail: "store contains queryable segments and events",
		},
		{
			Name:   "partial_queries",
			Passed: allBenchmarkRunsPartial(benchmark),
			Detail: "trace, service p99, and top-error benchmarks use partial/indexed paths",
		},
		{
			Name:   "explain_recall",
			Passed: recall.SlowTraceRecall >= 0.99 && recall.RelatedLogRecall >= 0.99 && recall.CandidateCauseRecall >= 0.99 && recall.TopCandidateMatch,
			Detail: "indexed explain matches full reconstruction on key RCA fields",
		},
		{
			Name:   "indexed_explain_cost",
			Passed: recall.IndexedIndexOnly && recall.IndexedBytesRead == 0 && recall.IndexedRecordsRead < recall.FullRecordsRead,
			Detail: "indexed explain avoids compact event reads and inspects fewer records than full reconstruction",
		},
	}
	ready := true
	for _, criterion := range criteria {
		if !criterion.Passed {
			ready = false
			break
		}
	}
	return ReadinessReport{
		Stats:           stats,
		Benchmark:       benchmark,
		ExplainRecall:   recall,
		Criteria:        criteria,
		ReadyForProject: ready,
	}, nil
}

func allBenchmarkRunsPartial(report QueryBenchmarkReport) bool {
	if len(report.Runs) == 0 {
		return false
	}
	for _, run := range report.Runs {
		if !run.Partial || run.RecordsRead == 0 {
			return false
		}
	}
	return true
}
