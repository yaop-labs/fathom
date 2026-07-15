package fathom

type CompactStats struct {
	StringTableEntries      int                    `json:"string_table_entries"`
	StringTablePayloadBytes int                    `json:"string_table_payload_bytes"`
	MotifCount              int                    `json:"motif_count"`
	RetainedEvents          int                    `json:"retained_events"`
	Edges                   int                    `json:"edges"`
	RetentionClasses        map[RetentionClass]int `json:"retention_classes"`
	DerivableAttrsOmitted   map[string]int         `json:"derivable_attrs_omitted"`
}

func EstimateCompactStats(segment Segment) CompactStats {
	table := buildStringTable(segment)
	stringBytes := 0
	for _, value := range table.strings {
		stringBytes += len(value)
	}
	retention := map[RetentionClass]int{}
	omitted := map[string]int{}
	for _, retained := range segment.Events {
		retention[retained.Retention]++
		if retained.Retention == RetainMotifDelta {
			if _, ok := retained.Event.Attrs["http.method"]; ok {
				omitted["http.method"]++
			}
		}
	}
	return CompactStats{
		StringTableEntries:      len(table.strings),
		StringTablePayloadBytes: stringBytes,
		MotifCount:              len(segment.Motifs),
		RetainedEvents:          len(segment.Events),
		Edges:                   len(segment.Edges),
		RetentionClasses:        retention,
		DerivableAttrsOmitted:   omitted,
	}
}
