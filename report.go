package fathom

import (
	"fmt"
	"os"
	"strings"
)

func WriteExperimentReport(segment Segment, comparison SizeComparison, path string) error {
	physical, err := EstimatePhysicalSize(segment)
	if err != nil {
		return err
	}
	utility := EvaluateUtility(eventsFromSegment(segment), segment)
	parity := QueryParity(segment)
	summary := SegmentSummary(segment)

	var b strings.Builder
	b.WriteString("# CROS-0 Experiment Report\n\n")
	fmt.Fprintf(&b, "- events: %d\n", summary.EventCount)
	fmt.Fprintf(&b, "- edges: %d\n", summary.EdgeCount)
	fmt.Fprintf(&b, "- motifs: %d\n", summary.MotifCount)
	fmt.Fprintf(&b, "- flat JSON bytes: %d\n", comparison.FlatBytes)
	fmt.Fprintf(&b, "- flat Parquet bytes: %d\n", comparison.FlatParquetBytes)
	fmt.Fprintf(&b, "- compact CROS bytes: %d\n", comparison.CompactCROSBytes)
	fmt.Fprintf(&b, "- logical CROS estimate bytes: %d\n", physical.LogicalCROSBytes)
	fmt.Fprintf(&b, "- compact CROS / flat JSON: %.4f\n", comparison.CompactCROSRatio)
	fmt.Fprintf(&b, "- compact CROS / flat Parquet: %.4f\n", comparison.CompactOverParquet)
	fmt.Fprintf(&b, "- logical CROS / flat JSON: %.4f\n", physical.RatioLogicalOverFlat)
	fmt.Fprintf(&b, "- event recall: %.4f\n", utility.EventIDRecall)
	fmt.Fprintf(&b, "- trace coverage: %.4f\n", utility.TraceIDCoverage)
	fmt.Fprintf(&b, "- error/debug retention recall: %.4f\n", utility.ErrorDebugRetentionRecall)
	fmt.Fprintf(&b, "- query parity exact: %v\n\n", parity.AllExact)

	b.WriteString("## Retention Classes\n\n")
	for _, key := range []RetentionClass{RetainMotifDelta, RetainResidual, RetainRawEpisode, RetainSketchOnly} {
		if count := summary.RetentionClasses[key]; count > 0 {
			fmt.Fprintf(&b, "- %s: %d\n", key, count)
		}
	}

	b.WriteString("\n## Interpretation\n\n")
	b.WriteString("This report is a prototype measurement artifact. Compact CROS is a real binary file, while logical CROS is a model of a more refined physical layout. Neither result is a paper claim until validated on larger external corpora.\n")

	return os.WriteFile(path, []byte(b.String()), 0o644)
}
