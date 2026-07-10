package fathom

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// WriteSegmentLean writes only the artifacts the engine reads back: the
// compact segment plus its binary indexes. This is the serving ingest path;
// WriteSegment additionally emits JSON twins, Parquet and verification
// reports for research runs.
func WriteSegmentLean(segment Segment, outDir string) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	compactIndex, err := WriteCompactCROSWithIndex(segment, filepath.Join(outDir, "compact_cros.bin"))
	if err != nil {
		return err
	}
	if err := WriteCompactFileIndexBinary(compactIndex, outDir); err != nil {
		return err
	}
	if err := WriteSegmentIndexBinary(BuildSegmentIndex(segment), outDir); err != nil {
		return err
	}
	return WriteIncidentIndexBinary(BuildIncidentIndex(segment), outDir)
}

func WriteSegment(segment Segment, outDir string) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	sizeComparison, err := CompareSizes(segment)
	if err != nil {
		return err
	}
	parquetPath := filepath.Join(outDir, "flat_events.parquet")
	if err := WriteFlatParquet(segment, parquetPath); err != nil {
		return err
	}
	parquetSize, err := FileSize(parquetPath)
	if err != nil {
		return err
	}
	sizeComparison = WithParquetSize(sizeComparison, parquetSize)
	compactPath := filepath.Join(outDir, "compact_cros.bin")
	compactFileIndex, err := WriteCompactCROSWithIndex(segment, compactPath)
	if err != nil {
		return err
	}
	if err := WriteCompactFileIndex(compactFileIndex, outDir); err != nil {
		return err
	}
	if err := WriteCompactFileIndexBinary(compactFileIndex, outDir); err != nil {
		return err
	}
	compactSize, err := FileSize(compactPath)
	if err != nil {
		return err
	}
	sizeComparison = WithCompactCROSSize(sizeComparison, compactSize)
	reconstruction, err := CompactReconstruction(segment, compactPath)
	if err != nil {
		return err
	}
	if err := WriteExperimentReport(segment, sizeComparison, filepath.Join(outDir, "experiment_report.md")); err != nil {
		return err
	}
	segmentIndex := BuildSegmentIndex(segment)
	if err := WriteSegmentIndex(segmentIndex, outDir); err != nil {
		return err
	}
	if err := WriteSegmentIndexBinary(segmentIndex, outDir); err != nil {
		return err
	}
	incidentIndex := BuildIncidentIndex(segment)
	if err := WriteIncidentIndex(incidentIndex, outDir); err != nil {
		return err
	}
	if err := WriteIncidentIndexBinary(incidentIndex, outDir); err != nil {
		return err
	}

	manifest := Manifest{
		FormatVersion: "cros-0-json-go",
		SegmentID:     segment.SegmentID,
		EventCount:    len(segment.Events),
		EdgeCount:     len(segment.Edges),
		MotifCount:    len(segment.Motifs),
	}
	files := map[string]any{
		"manifest.json":               manifest,
		"event_atoms.json":            segment.Events,
		"causal_edges.json":           segment.Edges,
		"flat_events.json":            FlatBaseline(segment),
		"incident_index.json":         incidentIndex,
		"motif_dictionary.json":       segment.Motifs,
		"physical_size_model.json":    mustPhysicalSizeModel(segment),
		"compact_reconstruction.json": reconstruction,
		"compact_file_index.json":     compactFileIndex,
		"compact_stats.json":          EstimateCompactStats(segment),
		"query_certificates.json":     segment.Certificates,
		"query_results.json":          RunQueries(segment),
		"query_parity.json":           QueryParity(segment),
		"segment_index.json":          segmentIndex,
		"size_comparison.json":        sizeComparison,
		"summary.json":                SegmentSummary(segment),
		"utility_report.json":         EvaluateUtility(eventsFromSegment(segment), segment),
	}
	for name, payload := range files {
		if err := writeJSON(filepath.Join(outDir, name), payload); err != nil {
			return err
		}
	}
	return nil
}

func mustPhysicalSizeModel(segment Segment) PhysicalSizeModel {
	model, err := EstimatePhysicalSize(segment)
	if err != nil {
		return PhysicalSizeModel{}
	}
	return model
}

func eventsFromSegment(segment Segment) []EventAtom {
	events := make([]EventAtom, 0, len(segment.Events))
	for _, retained := range segment.Events {
		events = append(events, retained.Event)
	}
	return events
}

func writeJSON(path string, payload any) error {
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}
