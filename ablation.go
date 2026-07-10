package fathom

type AblationReport struct {
	SourceEventCount     int           `json:"source_event_count"`
	Runs                 []AblationRun `json:"runs"`
	BestByLogicalSize    *AblationRun  `json:"best_by_logical_size,omitempty"`
	BestUtilityUnderFlat *AblationRun  `json:"best_utility_under_flat,omitempty"`
}

type AblationRun struct {
	Options      EncodeOptions     `json:"options"`
	Summary      Summary           `json:"summary"`
	PhysicalSize PhysicalSizeModel `json:"physical_size"`
	Utility      UtilityReport     `json:"utility"`
}

func RunAblation(events []EventAtom) (AblationReport, error) {
	minSupports := []int{2, 3, 5, 10}
	rawThresholds := []float64{2.5, 3, 4}
	residualThresholds := []float64{1, 1.5, 2}
	report := AblationReport{SourceEventCount: len(events)}

	for _, support := range minSupports {
		for _, rawThreshold := range rawThresholds {
			for _, residualThreshold := range residualThresholds {
				if residualThreshold >= rawThreshold {
					continue
				}
				options := EncodeOptions{
					MinMotifSupport:   support,
					RawThreshold:      rawThreshold,
					ResidualThreshold: residualThreshold,
				}.normalized()
				segment := EncodeSegmentWithOptions(events, "ablation", options)
				size, err := EstimatePhysicalSize(segment)
				if err != nil {
					return AblationReport{}, err
				}
				run := AblationRun{
					Options:      options,
					Summary:      SegmentSummary(segment),
					PhysicalSize: size,
					Utility:      EvaluateUtility(events, segment),
				}
				report.Runs = append(report.Runs, run)
				if report.BestByLogicalSize == nil || run.PhysicalSize.LogicalCROSBytes < report.BestByLogicalSize.PhysicalSize.LogicalCROSBytes {
					copyRun := run
					report.BestByLogicalSize = &copyRun
				}
				if run.PhysicalSize.LogicalCROSBytes <= run.PhysicalSize.FlatJSONBytes && run.Utility.ErrorDebugRetentionRecall >= 1 {
					if report.BestUtilityUnderFlat == nil || run.PhysicalSize.LogicalCROSBytes < report.BestUtilityUnderFlat.PhysicalSize.LogicalCROSBytes {
						copyRun := run
						report.BestUtilityUnderFlat = &copyRun
					}
				}
			}
		}
	}
	return report, nil
}
