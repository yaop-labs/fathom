package fathom

type CompactReconstructionReport struct {
	DecodedEvents int               `json:"decoded_events"`
	DecodedEdges  int               `json:"decoded_edges"`
	DecodedMotifs int               `json:"decoded_motifs"`
	QueryParity   QueryParityReport `json:"query_parity"`
	Utility       UtilityReport     `json:"utility"`
}

func CompactReconstruction(segment Segment, compactPath string) (CompactReconstructionReport, error) {
	decoded, err := ReadCompactCROS(compactPath)
	if err != nil {
		return CompactReconstructionReport{}, err
	}
	return CompactReconstructionReport{
		DecodedEvents: len(decoded.Events),
		DecodedEdges:  len(decoded.Edges),
		DecodedMotifs: len(decoded.Motifs),
		QueryParity:   QueryParityBetween(segment, decoded),
		Utility:       EvaluateUtility(eventsFromSegment(segment), decoded),
	}, nil
}
