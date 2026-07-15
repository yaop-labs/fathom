package fathom

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
)

type SegmentIndex struct {
	SegmentID   string         `json:"segment_id"`
	MinTimeNS   int64          `json:"min_time_ns"`
	MaxTimeNS   int64          `json:"max_time_ns"`
	Services    []string       `json:"services"`
	TraceIDs    []string       `json:"trace_ids"`
	MetricNames []string       `json:"metric_names"`
	ErrorCount  int            `json:"error_count"`
	Retention   map[string]int `json:"retention"`
	EventCount  int            `json:"event_count"`
	EdgeCount   int            `json:"edge_count"`
}

func BuildSegmentIndex(segment Segment) SegmentIndex {
	services := map[string]bool{}
	traceIDs := map[string]bool{}
	metricNames := map[string]bool{}
	retention := map[string]int{}
	index := SegmentIndex{
		SegmentID:  segment.SegmentID,
		Retention:  retention,
		EventCount: len(segment.Events),
		EdgeCount:  len(segment.Edges),
	}
	for i, retained := range segment.Events {
		event := retained.Event
		if i == 0 || event.TsStartNS < index.MinTimeNS {
			index.MinTimeNS = event.TsStartNS
		}
		if i == 0 || event.TsStartNS > index.MaxTimeNS {
			index.MaxTimeNS = event.TsStartNS
		}
		if event.ServiceName != "" {
			services[event.ServiceName] = true
		}
		if event.TraceID != "" {
			traceIDs[event.TraceID] = true
		}
		if event.MetricName != "" {
			metricNames[event.MetricName] = true
		}
		if isErrorDebugEvent(event) {
			index.ErrorCount++
		}
		retention[string(retained.Retention)]++
	}
	index.Services = sortedKeys(services)
	index.TraceIDs = sortedKeys(traceIDs)
	index.MetricNames = sortedKeys(metricNames)
	return index
}

func WriteSegmentIndex(index SegmentIndex, dir string) error {
	data, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(filepath.Join(dir, "segment_index.json"), data, 0o644)
}

func ReadSegmentIndex(dir string) (SegmentIndex, error) {
	data, err := os.ReadFile(filepath.Join(dir, "segment_index.json"))
	if err != nil {
		return SegmentIndex{}, err
	}
	var index SegmentIndex
	if err := json.Unmarshal(data, &index); err != nil {
		return SegmentIndex{}, err
	}
	return index, nil
}

func sortedKeys(values map[string]bool) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func containsSorted(values []string, needle string) bool {
	i := sort.SearchStrings(values, needle)
	return i < len(values) && values[i] == needle
}
