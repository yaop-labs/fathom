package fathom

type QueryKind string

const (
	QueryAll        QueryKind = "all"
	QueryTraceID    QueryKind = "trace_by_id"
	QueryServiceP99 QueryKind = "p99_by_service"
	QueryTopErrors  QueryKind = "top_errors"
)

type QueryFilter struct {
	Kind       QueryKind `json:"kind"`
	TraceID    string    `json:"trace_id,omitempty"`
	Service    string    `json:"service,omitempty"`
	StartNS    int64     `json:"start_ns,omitempty"`
	EndNS      int64     `json:"end_ns,omitempty"`
	ErrorsOnly bool      `json:"errors_only,omitempty"`
}

type QueryPlan struct {
	Filter          QueryFilter    `json:"filter"`
	SegmentsTotal   int            `json:"segments_total"`
	SegmentsScanned int            `json:"segments_scanned"`
	SegmentsSkipped int            `json:"segments_skipped"`
	Selected        []CatalogEntry `json:"selected"`
	Skipped         []string       `json:"skipped"`
}

func PlanSegments(entries []CatalogEntry, indexes map[string]SegmentIndex, filter QueryFilter) QueryPlan {
	plan := QueryPlan{Filter: filter, SegmentsTotal: len(entries)}
	for _, entry := range entries {
		index := indexes[entry.SegmentID]
		if segmentMayMatch(index, filter) {
			plan.Selected = append(plan.Selected, entry)
		} else {
			plan.Skipped = append(plan.Skipped, entry.SegmentID)
		}
	}
	plan.SegmentsScanned = len(plan.Selected)
	plan.SegmentsSkipped = len(plan.Skipped)
	return plan
}

func segmentMayMatch(index SegmentIndex, filter QueryFilter) bool {
	if filter.StartNS != 0 && index.MaxTimeNS < filter.StartNS {
		return false
	}
	if filter.EndNS != 0 && index.MinTimeNS > filter.EndNS {
		return false
	}
	if filter.TraceID != "" && !containsSorted(index.TraceIDs, filter.TraceID) {
		return false
	}
	if filter.Service != "" && !containsSorted(index.Services, filter.Service) {
		return false
	}
	if filter.ErrorsOnly && index.ErrorCount == 0 {
		return false
	}
	return true
}
