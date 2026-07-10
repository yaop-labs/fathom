package fathom

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
)

const compactMagic = "CROS0B3\x00"

type stringTable struct {
	ids     map[string]uint32
	strings []string
}

type CompactFileIndex struct {
	FormatVersion string               `json:"format_version"`
	Events        []CompactEventOffset `json:"events"`
	ByTrace       map[string][]int     `json:"by_trace,omitempty"`
	ByService     map[string][]int     `json:"by_service,omitempty"`
	ErrorOrdinals []int                `json:"error_ordinals,omitempty"`
}

type CompactEventOffset struct {
	Ordinal   int            `json:"ordinal"`
	Offset    int64          `json:"offset"`
	Length    int64          `json:"length"`
	EventID   string         `json:"event_id"`
	TraceID   string         `json:"trace_id,omitempty"`
	Service   string         `json:"service,omitempty"`
	TsStartNS int64          `json:"ts_start_ns"`
	Retention RetentionClass `json:"retention"`
	IsError   bool           `json:"is_error,omitempty"`
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

func newStringTable() *stringTable {
	return &stringTable{ids: map[string]uint32{"": 0}, strings: []string{""}}
}

func (t *stringTable) add(value string) {
	if _, ok := t.ids[value]; ok {
		return
	}
	t.ids[value] = uint32(len(t.strings))
	t.strings = append(t.strings, value)
}

func (t *stringTable) id(value string) uint32 {
	return t.ids[value]
}

func WriteCompactCROS(segment Segment, path string) error {
	_, err := WriteCompactCROSWithIndex(segment, path)
	return err
}

func WriteCompactCROSWithIndex(segment Segment, path string) (CompactFileIndex, error) {
	file, err := os.Create(path)
	if err != nil {
		return CompactFileIndex{}, err
	}
	defer file.Close()

	table := buildStringTable(segment)
	cw := &countingWriter{w: file}
	w := bufio.NewWriter(cw)
	if _, err := w.WriteString(compactMagic); err != nil {
		return CompactFileIndex{}, err
	}
	if err := writeStringTable(w, table); err != nil {
		return CompactFileIndex{}, err
	}
	if err := writeMotifs(w, table, segment.Motifs); err != nil {
		return CompactFileIndex{}, err
	}
	index, err := writeEvents(w, cw, table, segment.Motifs, segment.Events)
	if err != nil {
		return CompactFileIndex{}, err
	}
	if err := writeEdges(w, segment.Events, segment.Edges); err != nil {
		return CompactFileIndex{}, err
	}
	if err := w.Flush(); err != nil {
		return CompactFileIndex{}, err
	}
	return index, nil
}

func ReadCompactCROS(path string) (Segment, error) {
	file, err := os.Open(path)
	if err != nil {
		return Segment{}, err
	}
	defer file.Close()

	r := bufio.NewReader(file)
	magic := make([]byte, len(compactMagic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return Segment{}, err
	}
	if string(magic) != compactMagic {
		return Segment{}, fmt.Errorf("invalid compact CROS magic %q", string(magic))
	}
	strings, err := readStringTable(r)
	if err != nil {
		return Segment{}, err
	}
	motifs, err := readMotifs(r, strings)
	if err != nil {
		return Segment{}, err
	}
	events, err := readEvents(r, strings, motifs)
	if err != nil {
		return Segment{}, err
	}
	edges, err := readEdges(r, events)
	if err != nil {
		return Segment{}, err
	}
	return Segment{
		SegmentID:    "compact-cros",
		Events:       events,
		Edges:        edges,
		Motifs:       motifs,
		Certificates: defaultCertificates(),
	}, nil
}

func buildStringTable(segment Segment) *stringTable {
	table := newStringTable()
	for _, motif := range segment.Motifs {
		table.add(motif.MotifID)
		for _, sig := range motif.Signature {
			table.add(sig.ServiceName)
			table.add(sig.OperationName)
			table.add(sig.StatusCode)
			table.add(string(sig.SignalKind))
		}
	}
	for _, retained := range segment.Events {
		event := retained.Event
		table.add(event.EventID)
		table.add(event.TraceID)
		table.add(event.SpanID)
		table.add(event.ParentSpanID)
		table.add(string(event.SignalKind))
		table.add(event.ServiceName)
		table.add(event.OperationName)
		table.add(event.StatusCode)
		table.add(event.MetricName)
		table.add(event.Body)
		table.add(retained.MotifID)
		table.add(retained.Reason)
		for key, value := range event.Attrs {
			table.add(key)
			if s, ok := value.(string); ok {
				table.add(s)
			}
		}
	}
	return table
}

func writeStringTable(w *bufio.Writer, table *stringTable) error {
	if err := writeU32(w, uint32(len(table.strings))); err != nil {
		return err
	}
	for _, value := range table.strings {
		if err := writeString(w, value); err != nil {
			return err
		}
	}
	return nil
}

func readStringTable(r *bufio.Reader) ([]string, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	out := make([]string, count)
	for i := range out {
		value, err := readString(r)
		if err != nil {
			return nil, err
		}
		out[i] = value
	}
	return out, nil
}

func writeMotifs(w *bufio.Writer, table *stringTable, motifs []Motif) error {
	if err := writeU32(w, uint32(len(motifs))); err != nil {
		return err
	}
	for _, motif := range motifs {
		if err := writeU32(w, table.id(motif.MotifID)); err != nil {
			return err
		}
		if err := writeU32(w, uint32(motif.Support)); err != nil {
			return err
		}
		if err := writeU32(w, uint32(len(motif.Signature))); err != nil {
			return err
		}
		for _, sig := range motif.Signature {
			for _, value := range []uint32{table.id(sig.ServiceName), table.id(sig.OperationName), table.id(sig.StatusCode), table.id(string(sig.SignalKind))} {
				if err := writeU32(w, value); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func readMotifs(r *bufio.Reader, strings []string) ([]Motif, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	motifs := make([]Motif, 0, count)
	for range count {
		id, err := readU32(r)
		if err != nil {
			return nil, err
		}
		support, err := readU32(r)
		if err != nil {
			return nil, err
		}
		sigCount, err := readU32(r)
		if err != nil {
			return nil, err
		}
		signature := make([]Signature, 0, sigCount)
		for range sigCount {
			service, err := readStringRef(r, strings)
			if err != nil {
				return nil, err
			}
			operation, err := readStringRef(r, strings)
			if err != nil {
				return nil, err
			}
			status, err := readStringRef(r, strings)
			if err != nil {
				return nil, err
			}
			kind, err := readStringRef(r, strings)
			if err != nil {
				return nil, err
			}
			signature = append(signature, Signature{ServiceName: service, OperationName: operation, StatusCode: status, SignalKind: SignalKind(kind)})
		}
		motifs = append(motifs, Motif{MotifID: stringAt(strings, id), Support: int(support), Signature: signature})
	}
	return motifs, nil
}

func writeEvents(w *bufio.Writer, cw *countingWriter, table *stringTable, motifs []Motif, events []RetainedEvent) (CompactFileIndex, error) {
	index := CompactFileIndex{
		FormatVersion: "compact-cros-index-v1",
		Events:        make([]CompactEventOffset, 0, len(events)),
		ByTrace:       map[string][]int{},
		ByService:     map[string][]int{},
	}
	if err := writeU32(w, uint32(len(events))); err != nil {
		return CompactFileIndex{}, err
	}
	positions := motifPositions(motifs)
	for ordinal, retained := range events {
		if err := w.Flush(); err != nil {
			return CompactFileIndex{}, err
		}
		offset := cw.n
		event := retained.Event
		if err := writeRetainedEventRecord(w, table, positions, retained); err != nil {
			return CompactFileIndex{}, err
		}
		if err := w.Flush(); err != nil {
			return CompactFileIndex{}, err
		}
		eventOffset := CompactEventOffset{
			Ordinal:   ordinal,
			Offset:    offset,
			Length:    cw.n - offset,
			EventID:   event.EventID,
			TraceID:   event.TraceID,
			Service:   event.ServiceName,
			TsStartNS: event.TsStartNS,
			Retention: retained.Retention,
			IsError:   isErrorDebugEvent(event),
		}
		index.Events = append(index.Events, eventOffset)
		if event.TraceID != "" {
			index.ByTrace[event.TraceID] = append(index.ByTrace[event.TraceID], ordinal)
		}
		if event.ServiceName != "" {
			index.ByService[event.ServiceName] = append(index.ByService[event.ServiceName], ordinal)
		}
		if eventOffset.IsError {
			index.ErrorOrdinals = append(index.ErrorOrdinals, ordinal)
		}
	}
	return index, nil
}

func readEvents(r *bufio.Reader, strings []string, motifs []Motif) ([]RetainedEvent, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	events := make([]RetainedEvent, 0, count)
	for range count {
		retained, err := readRetainedEventRecord(r, strings, motifs)
		if err != nil {
			return nil, err
		}
		events = append(events, retained)
	}
	return events, nil
}

func writeRetainedEventRecord(w *bufio.Writer, table *stringTable, positions map[string]int, retained RetainedEvent) error {
	event := retained.Event
	if err := writeU8(w, retentionCode(retained.Retention)); err != nil {
		return err
	}
	if err := writeU32(w, table.id(retained.MotifID)); err != nil {
		return err
	}
	if err := writeF64(w, retained.SurpriseScore); err != nil {
		return err
	}
	if err := writeU32(w, table.id(retained.Reason)); err != nil {
		return err
	}
	if retained.Retention == RetainMotifDelta && retained.MotifID != "" {
		if err := writeU32(w, uint32(positions[retained.MotifID+"\x1f"+event.Signature().Key()])); err != nil {
			return err
		}
		return writeMotifDeltaEvent(w, table, event)
	}
	return writeEvent(w, table, event)
}

func readRetainedEventRecord(r *bufio.Reader, strings []string, motifs []Motif) (RetainedEvent, error) {
	retentionRaw, err := readU8(r)
	if err != nil {
		return RetainedEvent{}, err
	}
	motifID, err := readStringRef(r, strings)
	if err != nil {
		return RetainedEvent{}, err
	}
	score, err := readF64(r)
	if err != nil {
		return RetainedEvent{}, err
	}
	reason, err := readStringRef(r, strings)
	if err != nil {
		return RetainedEvent{}, err
	}
	var event EventAtom
	if retentionFromCode(retentionRaw) == RetainMotifDelta && motifID != "" {
		position, err := readU32(r)
		if err != nil {
			return RetainedEvent{}, err
		}
		event, err = readMotifDeltaEvent(r, strings, motifSignature(motifs, motifID, int(position)))
		if err != nil {
			return RetainedEvent{}, err
		}
	} else {
		event, err = readEvent(r, strings)
		if err != nil {
			return RetainedEvent{}, err
		}
	}
	return RetainedEvent{
		Event:         event,
		Retention:     retentionFromCode(retentionRaw),
		SurpriseScore: score,
		MotifID:       motifID,
		Reason:        reason,
	}, nil
}

func motifPositions(motifs []Motif) map[string]int {
	positions := map[string]int{}
	for _, motif := range motifs {
		for i, sig := range motif.Signature {
			key := motif.MotifID + "\x1f" + sig.Key()
			if _, ok := positions[key]; !ok {
				positions[key] = i
			}
		}
	}
	return positions
}

func motifSignature(motifs []Motif, motifID string, position int) Signature {
	for _, motif := range motifs {
		if motif.MotifID == motifID && position >= 0 && position < len(motif.Signature) {
			return motif.Signature[position]
		}
	}
	return Signature{}
}

func writeMotifDeltaEvent(w *bufio.Writer, table *stringTable, event EventAtom) error {
	for _, value := range []uint32{
		table.id(event.EventID),
		table.id(event.TraceID),
		table.id(event.SpanID),
		table.id(event.ParentSpanID),
		table.id(event.MetricName),
		table.id(event.Body),
	} {
		if err := writeU32(w, value); err != nil {
			return err
		}
	}
	if err := writeI64(w, event.TsStartNS); err != nil {
		return err
	}
	hasEnd := event.TsEndNS != nil
	if err := writeBool(w, hasEnd); err != nil {
		return err
	}
	if hasEnd {
		if err := writeI64(w, *event.TsEndNS); err != nil {
			return err
		}
	}
	hasSeverity := event.Severity != nil
	if err := writeBool(w, hasSeverity); err != nil {
		return err
	}
	if hasSeverity {
		if err := writeI64(w, int64(*event.Severity)); err != nil {
			return err
		}
	}
	hasNumeric := event.NumericValue != nil
	if err := writeBool(w, hasNumeric); err != nil {
		return err
	}
	if hasNumeric {
		if err := writeF64(w, *event.NumericValue); err != nil {
			return err
		}
	}
	return writeAttrsFiltered(w, table, event.Attrs, map[string]bool{"http.method": true})
}

func readMotifDeltaEvent(r *bufio.Reader, strings []string, sig Signature) (EventAtom, error) {
	refs := make([]uint32, 6)
	for i := range refs {
		value, err := readU32(r)
		if err != nil {
			return EventAtom{}, err
		}
		refs[i] = value
	}
	ts, err := readI64(r)
	if err != nil {
		return EventAtom{}, err
	}
	var tsEnd *int64
	hasEnd, err := readBool(r)
	if err != nil {
		return EventAtom{}, err
	}
	if hasEnd {
		value, err := readI64(r)
		if err != nil {
			return EventAtom{}, err
		}
		tsEnd = &value
	}
	var severity *int
	hasSeverity, err := readBool(r)
	if err != nil {
		return EventAtom{}, err
	}
	if hasSeverity {
		value, err := readI64(r)
		if err != nil {
			return EventAtom{}, err
		}
		intValue := int(value)
		severity = &intValue
	}
	var numeric *float64
	hasNumeric, err := readBool(r)
	if err != nil {
		return EventAtom{}, err
	}
	if hasNumeric {
		value, err := readF64(r)
		if err != nil {
			return EventAtom{}, err
		}
		numeric = &value
	}
	attrs, err := readAttrs(r, strings)
	if err != nil {
		return EventAtom{}, err
	}
	if _, ok := attrs["http.method"]; !ok {
		if method := methodFromOperation(sig.OperationName); method != "" {
			attrs["http.method"] = method
		}
	}
	return EventAtom{
		EventID:       stringAt(strings, refs[0]),
		TraceID:       stringAt(strings, refs[1]),
		SpanID:        stringAt(strings, refs[2]),
		ParentSpanID:  stringAt(strings, refs[3]),
		MetricName:    stringAt(strings, refs[4]),
		Body:          stringAt(strings, refs[5]),
		SignalKind:    sig.SignalKind,
		ServiceName:   sig.ServiceName,
		OperationName: sig.OperationName,
		StatusCode:    sig.StatusCode,
		TsStartNS:     ts,
		TsEndNS:       tsEnd,
		Severity:      severity,
		NumericValue:  numeric,
		Attrs:         attrs,
	}, nil
}

func writeEvent(w *bufio.Writer, table *stringTable, event EventAtom) error {
	for _, value := range []uint32{
		table.id(event.EventID),
		table.id(string(event.SignalKind)),
		table.id(event.ServiceName),
		table.id(event.TraceID),
		table.id(event.SpanID),
		table.id(event.ParentSpanID),
		table.id(event.OperationName),
		table.id(event.StatusCode),
		table.id(event.MetricName),
		table.id(event.Body),
	} {
		if err := writeU32(w, value); err != nil {
			return err
		}
	}
	if err := writeI64(w, event.TsStartNS); err != nil {
		return err
	}
	hasEnd := event.TsEndNS != nil
	if err := writeBool(w, hasEnd); err != nil {
		return err
	}
	if hasEnd {
		if err := writeI64(w, *event.TsEndNS); err != nil {
			return err
		}
	}
	hasSeverity := event.Severity != nil
	if err := writeBool(w, hasSeverity); err != nil {
		return err
	}
	if hasSeverity {
		if err := writeI64(w, int64(*event.Severity)); err != nil {
			return err
		}
	}
	hasNumeric := event.NumericValue != nil
	if err := writeBool(w, hasNumeric); err != nil {
		return err
	}
	if hasNumeric {
		if err := writeF64(w, *event.NumericValue); err != nil {
			return err
		}
	}
	return writeAttrs(w, table, event.Attrs)
}

func readEvent(r *bufio.Reader, strings []string) (EventAtom, error) {
	refs := make([]uint32, 10)
	for i := range refs {
		value, err := readU32(r)
		if err != nil {
			return EventAtom{}, err
		}
		refs[i] = value
	}
	ts, err := readI64(r)
	if err != nil {
		return EventAtom{}, err
	}
	var tsEnd *int64
	hasEnd, err := readBool(r)
	if err != nil {
		return EventAtom{}, err
	}
	if hasEnd {
		value, err := readI64(r)
		if err != nil {
			return EventAtom{}, err
		}
		tsEnd = &value
	}
	var severity *int
	hasSeverity, err := readBool(r)
	if err != nil {
		return EventAtom{}, err
	}
	if hasSeverity {
		value, err := readI64(r)
		if err != nil {
			return EventAtom{}, err
		}
		intValue := int(value)
		severity = &intValue
	}
	var numeric *float64
	hasNumeric, err := readBool(r)
	if err != nil {
		return EventAtom{}, err
	}
	if hasNumeric {
		value, err := readF64(r)
		if err != nil {
			return EventAtom{}, err
		}
		numeric = &value
	}
	attrs, err := readAttrs(r, strings)
	if err != nil {
		return EventAtom{}, err
	}
	return EventAtom{
		EventID:       stringAt(strings, refs[0]),
		SignalKind:    SignalKind(stringAt(strings, refs[1])),
		ServiceName:   stringAt(strings, refs[2]),
		TraceID:       stringAt(strings, refs[3]),
		SpanID:        stringAt(strings, refs[4]),
		ParentSpanID:  stringAt(strings, refs[5]),
		OperationName: stringAt(strings, refs[6]),
		StatusCode:    stringAt(strings, refs[7]),
		MetricName:    stringAt(strings, refs[8]),
		Body:          stringAt(strings, refs[9]),
		TsStartNS:     ts,
		TsEndNS:       tsEnd,
		Severity:      severity,
		NumericValue:  numeric,
		Attrs:         attrs,
	}, nil
}

func writeAttrs(w *bufio.Writer, table *stringTable, attrs map[string]any) error {
	return writeAttrsFiltered(w, table, attrs, nil)
}

func writeAttrsFiltered(w *bufio.Writer, table *stringTable, attrs map[string]any, omit map[string]bool) error {
	keys := make([]string, 0, len(attrs))
	for key := range attrs {
		if omit[key] {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if err := writeU32(w, uint32(len(keys))); err != nil {
		return err
	}
	for _, key := range keys {
		if err := writeU32(w, table.id(key)); err != nil {
			return err
		}
		if err := writeAnyValue(w, table, attrs[key]); err != nil {
			return err
		}
	}
	return nil
}

func methodFromOperation(operation string) string {
	fields := strings.Fields(operation)
	if len(fields) == 0 {
		return ""
	}
	switch fields[0] {
	case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
		return fields[0]
	default:
		return ""
	}
}

func readAttrs(r *bufio.Reader, strings []string) (map[string]any, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	attrs := make(map[string]any, count)
	for range count {
		key, err := readStringRef(r, strings)
		if err != nil {
			return nil, err
		}
		value, err := readAnyValue(r, strings)
		if err != nil {
			return nil, err
		}
		attrs[key] = value
	}
	return attrs, nil
}

func writeAnyValue(w *bufio.Writer, table *stringTable, value any) error {
	switch typed := value.(type) {
	case string:
		if err := writeU8(w, 1); err != nil {
			return err
		}
		return writeU32(w, table.id(typed))
	case int:
		if err := writeU8(w, 2); err != nil {
			return err
		}
		return writeI64(w, int64(typed))
	case int64:
		if err := writeU8(w, 2); err != nil {
			return err
		}
		return writeI64(w, typed)
	case float64:
		if err := writeU8(w, 3); err != nil {
			return err
		}
		return writeF64(w, typed)
	case bool:
		if err := writeU8(w, 4); err != nil {
			return err
		}
		return writeBool(w, typed)
	default:
		if err := writeU8(w, 1); err != nil {
			return err
		}
		return writeU32(w, table.id(fmt.Sprint(value)))
	}
}

func readAnyValue(r *bufio.Reader, strings []string) (any, error) {
	kind, err := readU8(r)
	if err != nil {
		return nil, err
	}
	switch kind {
	case 1:
		return readStringRef(r, strings)
	case 2:
		return readI64(r)
	case 3:
		return readF64(r)
	case 4:
		return readBool(r)
	default:
		return nil, fmt.Errorf("unknown compact attr kind %d", kind)
	}
}

func writeEdges(w *bufio.Writer, events []RetainedEvent, edges []CausalEdge) error {
	if err := writeU32(w, uint32(len(edges))); err != nil {
		return err
	}
	eventOrdinals := map[string]uint32{}
	for i, event := range events {
		eventOrdinals[event.Event.EventID] = uint32(i)
	}
	for _, edge := range edges {
		if err := writeU32(w, eventOrdinals[edge.SrcEventID]); err != nil {
			return err
		}
		if err := writeU32(w, eventOrdinals[edge.DstEventID]); err != nil {
			return err
		}
		if err := writeU8(w, edgeCode(edge.EdgeType)); err != nil {
			return err
		}
		hasLag := edge.LagNS != nil
		if err := writeBool(w, hasLag); err != nil {
			return err
		}
		if hasLag {
			if err := writeI64(w, *edge.LagNS); err != nil {
				return err
			}
		}
	}
	return nil
}

func readEdges(r *bufio.Reader, events []RetainedEvent) ([]CausalEdge, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	edges := make([]CausalEdge, 0, count)
	for range count {
		src, err := readU32(r)
		if err != nil {
			return nil, err
		}
		dst, err := readU32(r)
		if err != nil {
			return nil, err
		}
		edgeTypeRaw, err := readU8(r)
		if err != nil {
			return nil, err
		}
		edgeType := edgeFromCode(edgeTypeRaw)
		var lag *int64
		hasLag, err := readBool(r)
		if err != nil {
			return nil, err
		}
		if hasLag {
			value, err := readI64(r)
			if err != nil {
				return nil, err
			}
			lag = &value
		}
		edges = append(edges, CausalEdge{
			SrcEventID: eventIDAt(events, src),
			DstEventID: eventIDAt(events, dst),
			EdgeType:   edgeType,
			Confidence: defaultEdgeConfidence(edgeType),
			Scope:      defaultEdgeScope(edgeType),
			LagNS:      lag,
		})
	}
	return edges, nil
}

func eventIDAt(events []RetainedEvent, ordinal uint32) string {
	if int(ordinal) >= len(events) {
		return ""
	}
	return events[ordinal].Event.EventID
}

func defaultCertificates() []QueryCertificate {
	return []QueryCertificate{
		{
			QueryClass:    "latency_p99_by_service",
			Algorithm:     "exact_from_compact_reconstruction",
			Guarantee:     map[string]any{"prototype": true},
			CoveredFields: []string{"service_name", "operation_name", "attrs.latency_ms"},
		},
		{
			QueryClass:    "top_error_messages",
			Algorithm:     "exact_from_compact_reconstruction",
			Guarantee:     map[string]any{"prototype": true},
			CoveredFields: []string{"body", "severity_number", "service_name"},
		},
	}
}

func retentionCode(retention RetentionClass) uint8 {
	switch retention {
	case RetainMotifDelta:
		return 1
	case RetainResidual:
		return 2
	case RetainRawEpisode:
		return 3
	default:
		return 0
	}
}

func edgeCode(edge EdgeType) uint8 {
	switch edge {
	case EdgeParentChild:
		return 1
	case EdgeHappensBefore:
		return 2
	case EdgeEntity:
		return 3
	case EdgeExemplar:
		return 4
	case EdgeConfig:
		return 5
	default:
		return 0
	}
}

func edgeFromCode(code uint8) EdgeType {
	switch code {
	case 1:
		return EdgeParentChild
	case 2:
		return EdgeHappensBefore
	case 3:
		return EdgeEntity
	case 4:
		return EdgeExemplar
	case 5:
		return EdgeConfig
	default:
		return ""
	}
}

func defaultEdgeConfidence(edge EdgeType) float64 {
	switch edge {
	case EdgeParentChild:
		return 1
	case EdgeHappensBefore:
		return 0.9
	case EdgeEntity:
		return 0.4
	default:
		return 0
	}
}

func defaultEdgeScope(edge EdgeType) string {
	switch edge {
	case EdgeParentChild:
		return "intra_trace"
	case EdgeHappensBefore:
		return "span_log"
	case EdgeEntity:
		return "same_service_window"
	default:
		return ""
	}
}

func retentionFromCode(code uint8) RetentionClass {
	switch code {
	case 1:
		return RetainMotifDelta
	case 2:
		return RetainResidual
	case 3:
		return RetainRawEpisode
	default:
		return RetainSketchOnly
	}
}

func stringAt(strings []string, id uint32) string {
	if int(id) >= len(strings) {
		return ""
	}
	return strings[id]
}

func readStringRef(r *bufio.Reader, strings []string) (string, error) {
	id, err := readU32(r)
	if err != nil {
		return "", err
	}
	return stringAt(strings, id), nil
}

func writeString(w *bufio.Writer, value string) error {
	return writeBytes(w, []byte(value))
}

func readString(r *bufio.Reader) (string, error) {
	data, err := readBytes(r)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func writeBytes(w *bufio.Writer, value []byte) error {
	if err := writeU32(w, uint32(len(value))); err != nil {
		return err
	}
	_, err := w.Write(value)
	return err
}

func readBytes(r *bufio.Reader) ([]byte, error) {
	size, err := readU32(r)
	if err != nil {
		return nil, err
	}
	data := make([]byte, size)
	_, err = io.ReadFull(r, data)
	return data, err
}

func writeBool(w *bufio.Writer, value bool) error {
	if value {
		return writeU8(w, 1)
	}
	return writeU8(w, 0)
}

func readBool(r *bufio.Reader) (bool, error) {
	value, err := readU8(r)
	return value != 0, err
}

func writeU8(w *bufio.Writer, value uint8) error {
	return w.WriteByte(value)
}

func readU8(r *bufio.Reader) (uint8, error) {
	return r.ReadByte()
}

func writeU32(w *bufio.Writer, value uint32) error {
	return binary.Write(w, binary.LittleEndian, value)
}

func readU32(r *bufio.Reader) (uint32, error) {
	var value uint32
	err := binary.Read(r, binary.LittleEndian, &value)
	return value, err
}

func writeI64(w *bufio.Writer, value int64) error {
	return binary.Write(w, binary.LittleEndian, value)
}

func readI64(r *bufio.Reader) (int64, error) {
	var value int64
	err := binary.Read(r, binary.LittleEndian, &value)
	return value, err
}

func writeF64(w *bufio.Writer, value float64) error {
	return writeU64(w, math.Float64bits(value))
}

func readF64(r *bufio.Reader) (float64, error) {
	value, err := readU64(r)
	return math.Float64frombits(value), err
}

func writeU64(w *bufio.Writer, value uint64) error {
	return binary.Write(w, binary.LittleEndian, value)
}

func readU64(r *bufio.Reader) (uint64, error) {
	var value uint64
	err := binary.Read(r, binary.LittleEndian, &value)
	return value, err
}
