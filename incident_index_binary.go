package fathom

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// CROS2 adds span identity and exact interval bounds. ReadBestIncidentIndex
// rebuilds older indexes from their compact segment when possible.
const incidentIndexMagic = "CROS2INC"

func WriteIncidentIndexBinary(index IncidentIndex, dir string) error {
	file, err := os.Create(filepath.Join(dir, "incident_index.bin"))
	if err != nil {
		return err
	}
	defer file.Close()

	w := bufio.NewWriter(file)
	if _, err := w.WriteString(incidentIndexMagic); err != nil {
		return err
	}
	if err := writeString(w, index.SegmentID); err != nil {
		return err
	}
	services := make([]string, 0, len(index.ServiceSpans))
	for service := range index.ServiceSpans {
		services = append(services, service)
	}
	sort.Strings(services)
	if err := writeU32(w, uint32(len(services))); err != nil {
		return err
	}
	for _, service := range services {
		if err := writeString(w, service); err != nil {
			return err
		}
		spans := index.ServiceSpans[service]
		if err := writeU32(w, uint32(len(spans))); err != nil {
			return err
		}
		for _, span := range spans {
			if err := writeIncidentSpanAnchor(w, span); err != nil {
				return err
			}
		}
	}
	traceIDs := make([]string, 0, len(index.TraceSpans))
	for traceID := range index.TraceSpans {
		traceIDs = append(traceIDs, traceID)
	}
	sort.Strings(traceIDs)
	if err := writeU32(w, uint32(len(traceIDs))); err != nil {
		return err
	}
	for _, traceID := range traceIDs {
		if err := writeString(w, traceID); err != nil {
			return err
		}
		spans := index.TraceSpans[traceID]
		if err := writeU32(w, uint32(len(spans))); err != nil {
			return err
		}
		for _, span := range spans {
			if err := writeIncidentSpanAnchor(w, span); err != nil {
				return err
			}
		}
	}
	if err := writeU32(w, uint32(len(index.ErrorLogs))); err != nil {
		return err
	}
	for _, log := range index.ErrorLogs {
		if err := writeIncidentLogAnchor(w, log); err != nil {
			return err
		}
	}
	return w.Flush()
}

func ReadIncidentIndexBinary(dir string) (IncidentIndex, error) {
	file, err := os.Open(filepath.Join(dir, "incident_index.bin"))
	if err != nil {
		return IncidentIndex{}, err
	}
	defer file.Close()

	r := bufio.NewReader(file)
	magic := make([]byte, len(incidentIndexMagic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return IncidentIndex{}, err
	}
	if string(magic) != incidentIndexMagic {
		return IncidentIndex{}, fmt.Errorf("invalid incident index magic %q", string(magic))
	}
	segmentID, err := readString(r)
	if err != nil {
		return IncidentIndex{}, err
	}
	serviceCount, err := readU32(r)
	if err != nil {
		return IncidentIndex{}, err
	}
	index := IncidentIndex{
		FormatVersion: "cros-incident-index-bin-v2",
		SegmentID:     segmentID,
		ServiceSpans:  map[string][]IncidentSpanAnchor{},
		TraceSpans:    map[string][]IncidentSpanAnchor{},
	}
	for range serviceCount {
		service, err := readString(r)
		if err != nil {
			return IncidentIndex{}, err
		}
		spanCount, err := readU32(r)
		if err != nil {
			return IncidentIndex{}, err
		}
		spans := make([]IncidentSpanAnchor, 0, spanCount)
		for range spanCount {
			span, err := readIncidentSpanAnchor(r)
			if err != nil {
				return IncidentIndex{}, err
			}
			spans = append(spans, span)
		}
		index.ServiceSpans[service] = spans
	}
	traceCount, err := readU32(r)
	if err != nil {
		return IncidentIndex{}, err
	}
	for range traceCount {
		traceID, err := readString(r)
		if err != nil {
			return IncidentIndex{}, err
		}
		spanCount, err := readU32(r)
		if err != nil {
			return IncidentIndex{}, err
		}
		spans := make([]IncidentSpanAnchor, 0, spanCount)
		for range spanCount {
			span, err := readIncidentSpanAnchor(r)
			if err != nil {
				return IncidentIndex{}, err
			}
			spans = append(spans, span)
		}
		index.TraceSpans[traceID] = spans
	}
	logCount, err := readU32(r)
	if err != nil {
		return IncidentIndex{}, err
	}
	index.ErrorLogs = make([]IncidentLogAnchor, 0, logCount)
	for range logCount {
		log, err := readIncidentLogAnchor(r)
		if err != nil {
			return IncidentIndex{}, err
		}
		index.ErrorLogs = append(index.ErrorLogs, log)
	}
	return index, nil
}

func ReadBestIncidentIndex(dir string) (IncidentIndex, error) {
	index, err := ReadIncidentIndexBinary(dir)
	if err == nil {
		return index, nil
	}
	jsonIndex, jsonErr := ReadIncidentIndex(dir)
	if jsonErr == nil && jsonIndex.FormatVersion == "cros-incident-index-v2" {
		return jsonIndex, nil
	}
	segment, segmentErr := ReadCompactCROS(filepath.Join(dir, "compact_cros.bin"))
	if segmentErr == nil {
		if jsonErr == nil {
			segment.SegmentID = jsonIndex.SegmentID
		}
		return BuildIncidentIndex(segment), nil
	}
	if jsonErr == nil {
		// Last-resort compatibility for a damaged compact file. These anchors do
		// not carry parent identity, so explain safely falls back to inclusive
		// latency instead of treating a missing exclusive value as zero.
		return jsonIndex, nil
	}
	return IncidentIndex{}, fmt.Errorf("read incident index: binary: %v; json: %v; compact rebuild: %w", err, jsonErr, segmentErr)
}

func writeIncidentSpanAnchor(w *bufio.Writer, anchor IncidentSpanAnchor) error {
	if err := writeU32(w, uint32(anchor.Ordinal)); err != nil {
		return err
	}
	for _, value := range []string{anchor.EventID, anchor.TraceID, anchor.SpanID, anchor.ParentSpanID, anchor.Service, anchor.OperationName, anchor.StatusCode} {
		if err := writeString(w, value); err != nil {
			return err
		}
	}
	if err := writeI64(w, anchor.TsStartNS); err != nil {
		return err
	}
	if err := writeI64(w, anchor.TsEndNS); err != nil {
		return err
	}
	if err := writeF64(w, anchor.LatencyMS); err != nil {
		return err
	}
	if err := writeF64(w, anchor.ExclusiveLatencyMS); err != nil {
		return err
	}
	return writeBool(w, anchor.IsError)
}

func readIncidentSpanAnchor(r *bufio.Reader) (IncidentSpanAnchor, error) {
	ordinal, err := readU32(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	eventID, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	traceID, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	spanID, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	parentSpanID, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	service, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	operation, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	status, err := readString(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	ts, err := readI64(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	tsEnd, err := readI64(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	latency, err := readF64(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	exclusive, err := readF64(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	isError, err := readBool(r)
	if err != nil {
		return IncidentSpanAnchor{}, err
	}
	return IncidentSpanAnchor{
		Ordinal:            int(ordinal),
		EventID:            eventID,
		TraceID:            traceID,
		SpanID:             spanID,
		ParentSpanID:       parentSpanID,
		Service:            service,
		OperationName:      operation,
		TsStartNS:          ts,
		TsEndNS:            tsEnd,
		LatencyMS:          latency,
		ExclusiveLatencyMS: exclusive,
		StatusCode:         status,
		IsError:            isError,
	}, nil
}

func writeIncidentLogAnchor(w *bufio.Writer, anchor IncidentLogAnchor) error {
	if err := writeU32(w, uint32(anchor.Ordinal)); err != nil {
		return err
	}
	for _, value := range []string{anchor.EventID, anchor.TraceID, anchor.Service, anchor.Body} {
		if err := writeString(w, value); err != nil {
			return err
		}
	}
	if err := writeI64(w, anchor.TsStartNS); err != nil {
		return err
	}
	return writeU32(w, uint32(anchor.Severity))
}

func readIncidentLogAnchor(r *bufio.Reader) (IncidentLogAnchor, error) {
	ordinal, err := readU32(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	eventID, err := readString(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	traceID, err := readString(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	service, err := readString(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	body, err := readString(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	ts, err := readI64(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	severity, err := readU32(r)
	if err != nil {
		return IncidentLogAnchor{}, err
	}
	return IncidentLogAnchor{
		Ordinal:   int(ordinal),
		EventID:   eventID,
		TraceID:   traceID,
		Service:   service,
		TsStartNS: ts,
		Severity:  int(severity),
		Body:      body,
	}, nil
}
