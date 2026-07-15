package fathom

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type Engine struct {
	Root          string
	mu            sync.Mutex
	knownServices map[string]bool
}

type Catalog struct {
	FormatVersion string         `json:"format_version"`
	Segments      []CatalogEntry `json:"segments"`
}

type CatalogEntry struct {
	SegmentID  string `json:"segment_id"`
	Path       string `json:"path"`
	MinTimeNS  int64  `json:"min_time_ns"`
	MaxTimeNS  int64  `json:"max_time_ns"`
	ErrorCount int    `json:"error_count"`
	EventCount int    `json:"event_count"`
	EdgeCount  int    `json:"edge_count"`
	MotifCount int    `json:"motif_count"`
	CreatedAt  string `json:"created_at"`
}

type EngineStats struct {
	SegmentCount int `json:"segment_count"`
	EventCount   int `json:"event_count"`
	EdgeCount    int `json:"edge_count"`
	MotifCount   int `json:"motif_count"`
}

func OpenEngine(root string) (*Engine, error) {
	if err := os.MkdirAll(filepath.Join(root, "segments"), 0o755); err != nil {
		return nil, err
	}
	engine := &Engine{Root: root, knownServices: map[string]bool{}}
	catalog, err := engine.LoadCatalog()
	if err != nil {
		return nil, err
	}
	if err := engine.loadKnownServices(catalog); err != nil {
		return nil, err
	}
	return engine, nil
}

func (e *Engine) IngestEvents(segmentID string, events []EventAtom, options EncodeOptions) (CatalogEntry, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if segmentID == "" {
		segmentID = StableID("segment", time.Now().UTC().UnixNano(), len(events))
	}
	if len(options.KnownServices) == 0 {
		options.KnownServices = sortedKeys(e.knownServices)
	}
	segment := EncodeSegmentWithOptions(events, segmentID, options)
	return e.ingestSegmentLocked(segment)
}

// KnownServices returns the union of services observed by segments already in
// the catalog, sorted. Scoring treats anything outside this set as unseen, so
// the set must reflect the store state before the current batch.
func (e *Engine) KnownServices() ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return sortedKeys(e.knownServices), nil
}

func (e *Engine) loadKnownServices(catalog Catalog) error {
	for _, entry := range catalog.Segments {
		index, err := ReadBestSegmentIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return fmt.Errorf("read index %s: %w", entry.SegmentID, err)
		}
		for _, service := range index.Services {
			e.knownServices[service] = true
		}
	}
	return nil
}

func (e *Engine) IngestSegment(segment Segment) (CatalogEntry, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ingestSegmentLocked(segment)
}

func (e *Engine) ingestSegmentLocked(segment Segment) (CatalogEntry, error) {
	if segment.SegmentID == "" {
		segment.SegmentID = StableID("segment", len(segment.Events), len(segment.Edges))
	}
	relPath := filepath.Join("segments", segment.SegmentID)
	absPath := filepath.Join(e.Root, relPath)
	if err := WriteSegmentLean(segment, absPath); err != nil {
		return CatalogEntry{}, err
	}
	index := BuildSegmentIndex(segment)
	entry := CatalogEntry{
		SegmentID:  segment.SegmentID,
		Path:       relPath,
		MinTimeNS:  index.MinTimeNS,
		MaxTimeNS:  index.MaxTimeNS,
		ErrorCount: index.ErrorCount,
		EventCount: len(segment.Events),
		EdgeCount:  len(segment.Edges),
		MotifCount: len(segment.Motifs),
		CreatedAt:  time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := e.appendCatalog(entry); err != nil {
		return CatalogEntry{}, err
	}
	for _, service := range index.Services {
		e.knownServices[service] = true
	}
	return entry, nil
}

func (e *Engine) LoadCatalog() (Catalog, error) {
	path := filepath.Join(e.Root, "catalog.json")
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		catalog := Catalog{FormatVersion: "cros-engine-0", Segments: []CatalogEntry{}}
		return catalog, e.writeCatalog(catalog)
	}
	if err != nil {
		return Catalog{}, err
	}
	var catalog Catalog
	if err := json.Unmarshal(data, &catalog); err != nil {
		return Catalog{}, err
	}
	if catalog.FormatVersion == "" {
		catalog.FormatVersion = "cros-engine-0"
	}
	return catalog, nil
}

func (e *Engine) LoadSegment(entry CatalogEntry) (Segment, error) {
	path := filepath.Join(e.Root, entry.Path, "compact_cros.bin")
	segment, err := ReadCompactCROS(path)
	if err != nil {
		return Segment{}, fmt.Errorf("load segment %s: %w", entry.SegmentID, err)
	}
	segment.SegmentID = entry.SegmentID
	return segment, nil
}

func (e *Engine) LoadAllSegments() ([]Segment, error) {
	catalog, err := e.LoadCatalog()
	if err != nil {
		return nil, err
	}
	segments := make([]Segment, 0, len(catalog.Segments))
	for _, entry := range catalog.Segments {
		segment, err := e.LoadSegment(entry)
		if err != nil {
			return nil, err
		}
		segments = append(segments, segment)
	}
	return segments, nil
}

func (e *Engine) LoadIndexes() (map[string]SegmentIndex, error) {
	catalog, err := e.LoadCatalog()
	if err != nil {
		return nil, err
	}
	indexes := make(map[string]SegmentIndex, len(catalog.Segments))
	for _, entry := range catalog.Segments {
		index, err := ReadBestSegmentIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return nil, fmt.Errorf("read index %s: %w", entry.SegmentID, err)
		}
		indexes[entry.SegmentID] = index
	}
	return indexes, nil
}

func (e *Engine) Plan(filter QueryFilter) (QueryPlan, error) {
	catalog, err := e.LoadCatalog()
	if err != nil {
		return QueryPlan{}, err
	}
	indexes, err := e.LoadIndexes()
	if err != nil {
		return QueryPlan{}, err
	}
	return PlanSegments(catalog.Segments, indexes, filter), nil
}

func (e *Engine) LoadPlannedSegments(plan QueryPlan) ([]Segment, error) {
	segments := make([]Segment, 0, len(plan.Selected))
	for _, entry := range plan.Selected {
		segment, err := e.LoadSegment(entry)
		if err != nil {
			return nil, err
		}
		segments = append(segments, segment)
	}
	return segments, nil
}

func (e *Engine) MergedPlannedSegment(filter QueryFilter) (Segment, QueryPlan, error) {
	plan, err := e.Plan(filter)
	if err != nil {
		return Segment{}, QueryPlan{}, err
	}
	segments, err := e.LoadPlannedSegments(plan)
	if err != nil {
		return Segment{}, QueryPlan{}, err
	}
	return MergeSegments(segments), plan, nil
}

func (e *Engine) MergedSegment() (Segment, error) {
	segments, err := e.LoadAllSegments()
	if err != nil {
		return Segment{}, err
	}
	return MergeSegments(segments), nil
}

func (e *Engine) Stats() (EngineStats, error) {
	catalog, err := e.LoadCatalog()
	if err != nil {
		return EngineStats{}, err
	}
	stats := EngineStats{SegmentCount: len(catalog.Segments)}
	for _, entry := range catalog.Segments {
		stats.EventCount += entry.EventCount
		stats.EdgeCount += entry.EdgeCount
		stats.MotifCount += entry.MotifCount
	}
	return stats, nil
}

func (e *Engine) Queries() (QueryResults, error) {
	segment, err := e.MergedSegment()
	if err != nil {
		return QueryResults{}, err
	}
	return RunQueries(segment), nil
}

type PlannedQueryResults struct {
	Plan        QueryPlan    `json:"plan"`
	Partial     bool         `json:"partial"`
	RecordsRead int          `json:"records_read,omitempty"`
	BytesRead   int64        `json:"bytes_read,omitempty"`
	Results     QueryResults `json:"results"`
}

func (e *Engine) QueriesWithPlan(filter QueryFilter) (PlannedQueryResults, error) {
	if filter.Kind == QueryTraceID && filter.TraceID != "" {
		return e.traceQueryWithPlan(filter)
	}
	if filter.Kind == QueryServiceP99 && filter.Service != "" {
		return e.serviceP99QueryWithPlan(filter)
	}
	if filter.Kind == QueryTopErrors && filter.ErrorsOnly {
		return e.topErrorsQueryWithPlan(filter)
	}
	segment, plan, err := e.MergedPlannedSegment(filter)
	if err != nil {
		return PlannedQueryResults{}, err
	}
	return PlannedQueryResults{Plan: plan, Results: RunFilteredQueries(segment, filter)}, nil
}

func (e *Engine) traceQueryWithPlan(filter QueryFilter) (PlannedQueryResults, error) {
	plan, err := e.Plan(filter)
	if err != nil {
		return PlannedQueryResults{}, err
	}
	var events []EventAtom
	var bytesRead int64
	for _, entry := range plan.Selected {
		index, err := ReadBestCompactFileIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return PlannedQueryResults{}, err
		}
		bytesRead += CompactIndexBytesForOrdinals(index, index.ByTrace[filter.TraceID])
		traceEvents, err := ReadCompactTraceByID(filepath.Join(e.Root, entry.Path, "compact_cros.bin"), index, filter.TraceID)
		if err != nil {
			return PlannedQueryResults{}, err
		}
		events = append(events, traceEvents...)
	}
	return PlannedQueryResults{
		Plan:        plan,
		Partial:     true,
		RecordsRead: len(events),
		BytesRead:   bytesRead,
		Results:     QueryResults{TraceByID: sortEventsByTime(events)},
	}, nil
}

func (e *Engine) serviceP99QueryWithPlan(filter QueryFilter) (PlannedQueryResults, error) {
	plan, err := e.Plan(filter)
	if err != nil {
		return PlannedQueryResults{}, err
	}
	var events []EventAtom
	var bytesRead int64
	for _, entry := range plan.Selected {
		index, err := ReadBestCompactFileIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return PlannedQueryResults{}, err
		}
		bytesRead += CompactIndexBytesForOrdinals(index, index.ByService[filter.Service])
		serviceEvents, err := ReadCompactServiceEvents(filepath.Join(e.Root, entry.Path, "compact_cros.bin"), index, filter.Service)
		if err != nil {
			return PlannedQueryResults{}, err
		}
		events = append(events, serviceEvents...)
	}
	segment := segmentFromEvents(events)
	return PlannedQueryResults{
		Plan:        plan,
		Partial:     true,
		RecordsRead: len(events),
		BytesRead:   bytesRead,
		Results:     QueryResults{P99LatencyByService: filterP99Service(P99LatencyByService(segment), filter.Service)},
	}, nil
}

func (e *Engine) topErrorsQueryWithPlan(filter QueryFilter) (PlannedQueryResults, error) {
	plan, err := e.Plan(filter)
	if err != nil {
		return PlannedQueryResults{}, err
	}
	var events []EventAtom
	var bytesRead int64
	for _, entry := range plan.Selected {
		index, err := ReadBestCompactFileIndex(filepath.Join(e.Root, entry.Path))
		if err != nil {
			return PlannedQueryResults{}, err
		}
		bytesRead += CompactIndexBytesForOrdinals(index, index.ErrorOrdinals)
		errorEvents, err := ReadCompactErrorEvents(filepath.Join(e.Root, entry.Path, "compact_cros.bin"), index)
		if err != nil {
			return PlannedQueryResults{}, err
		}
		events = append(events, errorEvents...)
	}
	segment := segmentFromEvents(events)
	return PlannedQueryResults{
		Plan:        plan,
		Partial:     true,
		RecordsRead: len(events),
		BytesRead:   bytesRead,
		Results:     QueryResults{TopErrors: TopErrors(segment, 5)},
	}, nil
}

func (e *Engine) appendCatalog(entry CatalogEntry) error {
	catalog, err := e.LoadCatalog()
	if err != nil {
		return err
	}
	for i, existing := range catalog.Segments {
		if existing.SegmentID == entry.SegmentID {
			catalog.Segments[i] = entry
			return e.writeCatalog(catalog)
		}
	}
	catalog.Segments = append(catalog.Segments, entry)
	sort.Slice(catalog.Segments, func(i, j int) bool {
		return catalog.Segments[i].SegmentID < catalog.Segments[j].SegmentID
	})
	return e.writeCatalog(catalog)
}

// writeCatalog replaces catalog.json atomically (temp file + rename), so
// concurrent readers always observe a complete catalog and a crash mid-write
// cannot corrupt the store's only entry point.
func (e *Engine) writeCatalog(catalog Catalog) error {
	data, err := json.MarshalIndent(catalog, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(e.Root, "catalog-*.tmp")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(e.Root, "catalog.json")); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return nil
}

func MergeSegments(segments []Segment) Segment {
	var merged Segment
	merged.SegmentID = "merged"
	merged.Certificates = defaultCertificates()
	for _, segment := range segments {
		merged.Events = append(merged.Events, segment.Events...)
		merged.Edges = append(merged.Edges, segment.Edges...)
		merged.Motifs = append(merged.Motifs, segment.Motifs...)
	}
	sort.Slice(merged.Events, func(i, j int) bool {
		if merged.Events[i].Event.TsStartNS == merged.Events[j].Event.TsStartNS {
			return merged.Events[i].Event.EventID < merged.Events[j].Event.EventID
		}
		return merged.Events[i].Event.TsStartNS < merged.Events[j].Event.TsStartNS
	})
	return merged
}

func segmentFromEvents(events []EventAtom) Segment {
	retained := make([]RetainedEvent, 0, len(events))
	for _, event := range events {
		retained = append(retained, RetainedEvent{Event: event})
	}
	return Segment{SegmentID: "partial", Events: retained, Certificates: defaultCertificates()}
}
