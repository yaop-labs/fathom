package fathom

type PhysicalSizeModel struct {
	FlatJSONBytes          int64   `json:"flat_json_bytes"`
	LogicalCROSBytes       int64   `json:"logical_cros_bytes"`
	RatioLogicalOverFlat   float64 `json:"ratio_logical_over_flat"`
	MotifDictionaryBytes   int64   `json:"motif_dictionary_bytes"`
	MotifInstanceBytes     int64   `json:"motif_instance_bytes"`
	ResidualBytes          int64   `json:"residual_bytes"`
	RawEpisodeBytes        int64   `json:"raw_episode_bytes"`
	SketchBytes            int64   `json:"sketch_bytes"`
	EdgeBytes              int64   `json:"edge_bytes"`
	QueryCertificateBytes  int64   `json:"query_certificate_bytes"`
	VerboseSegmentJSONSize int64   `json:"verbose_segment_json_size"`
}

func EstimatePhysicalSize(segment Segment) (PhysicalSizeModel, error) {
	flatBytes, err := JSONSize(FlatBaseline(segment))
	if err != nil {
		return PhysicalSizeModel{}, err
	}
	verboseBytes, err := JSONSize(segment)
	if err != nil {
		return PhysicalSizeModel{}, err
	}
	certBytes, err := JSONSize(segment.Certificates)
	if err != nil {
		return PhysicalSizeModel{}, err
	}

	var motifDictBytes int64
	for _, motif := range segment.Motifs {
		motifDictBytes += 16
		for _, sig := range motif.Signature {
			motifDictBytes += int64(8 + len(sig.ServiceName) + len(sig.OperationName) + len(sig.StatusCode) + len(sig.SignalKind))
		}
	}

	var motifInstanceBytes, residualBytes, rawBytes, sketchBytes int64
	for _, retained := range segment.Events {
		switch retained.Retention {
		case RetainMotifDelta:
			motifInstanceBytes += estimateMotifInstanceBytes(retained.Event)
		case RetainResidual:
			n, err := JSONSize(retained.Event)
			if err != nil {
				return PhysicalSizeModel{}, err
			}
			residualBytes += n
		case RetainRawEpisode:
			n, err := JSONSize(retained.Event)
			if err != nil {
				return PhysicalSizeModel{}, err
			}
			rawBytes += n
		case RetainSketchOnly:
			sketchBytes += 16
		}
	}

	edgeBytes := int64(len(segment.Edges) * 48)
	total := motifDictBytes + motifInstanceBytes + residualBytes + rawBytes + sketchBytes + edgeBytes + certBytes
	ratio := 0.0
	if flatBytes > 0 {
		ratio = float64(total) / float64(flatBytes)
	}
	return PhysicalSizeModel{
		FlatJSONBytes:          flatBytes,
		LogicalCROSBytes:       total,
		RatioLogicalOverFlat:   round4(ratio),
		MotifDictionaryBytes:   motifDictBytes,
		MotifInstanceBytes:     motifInstanceBytes,
		ResidualBytes:          residualBytes,
		RawEpisodeBytes:        rawBytes,
		SketchBytes:            sketchBytes,
		EdgeBytes:              edgeBytes,
		QueryCertificateBytes:  certBytes,
		VerboseSegmentJSONSize: verboseBytes,
	}, nil
}

func estimateMotifInstanceBytes(event EventAtom) int64 {
	// motif_id + event timestamp delta + optional duration + ids needed for reconstruction.
	size := int64(4 + 8 + 16)
	if event.TsEndNS != nil {
		size += 4
	}
	if event.TraceID != "" {
		size += 16
	}
	if event.SpanID != "" {
		size += 8
	}
	if event.ParentSpanID != "" {
		size += 8
	}
	return size
}
