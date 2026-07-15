package fathom

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const segmentIndexMagic = "CROS0SIX"

func WriteSegmentIndexBinary(index SegmentIndex, dir string) error {
	file, err := os.Create(filepath.Join(dir, "segment_index.bin"))
	if err != nil {
		return err
	}
	defer file.Close()

	w := bufio.NewWriter(file)
	if _, err := w.WriteString(segmentIndexMagic); err != nil {
		return err
	}
	if err := writeString(w, index.SegmentID); err != nil {
		return err
	}
	if err := writeI64(w, index.MinTimeNS); err != nil {
		return err
	}
	if err := writeI64(w, index.MaxTimeNS); err != nil {
		return err
	}
	if err := writeStringList(w, index.Services); err != nil {
		return err
	}
	if err := writeStringList(w, index.TraceIDs); err != nil {
		return err
	}
	if err := writeStringList(w, index.MetricNames); err != nil {
		return err
	}
	if err := writeU32(w, uint32(index.ErrorCount)); err != nil {
		return err
	}
	if err := writeU32(w, uint32(index.EventCount)); err != nil {
		return err
	}
	if err := writeU32(w, uint32(index.EdgeCount)); err != nil {
		return err
	}
	if err := writeRetentionCounts(w, index.Retention); err != nil {
		return err
	}
	return w.Flush()
}

func ReadSegmentIndexBinary(dir string) (SegmentIndex, error) {
	file, err := os.Open(filepath.Join(dir, "segment_index.bin"))
	if err != nil {
		return SegmentIndex{}, err
	}
	defer file.Close()

	r := bufio.NewReader(file)
	magic := make([]byte, len(segmentIndexMagic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return SegmentIndex{}, err
	}
	if string(magic) != segmentIndexMagic {
		return SegmentIndex{}, fmt.Errorf("invalid segment index magic %q", string(magic))
	}
	segmentID, err := readString(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	minTimeNS, err := readI64(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	maxTimeNS, err := readI64(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	services, err := readStringList(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	traceIDs, err := readStringList(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	metricNames, err := readStringList(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	errorCount, err := readU32(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	eventCount, err := readU32(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	edgeCount, err := readU32(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	retention, err := readRetentionCounts(r)
	if err != nil {
		return SegmentIndex{}, err
	}
	return SegmentIndex{
		SegmentID:   segmentID,
		MinTimeNS:   minTimeNS,
		MaxTimeNS:   maxTimeNS,
		Services:    services,
		TraceIDs:    traceIDs,
		MetricNames: metricNames,
		ErrorCount:  int(errorCount),
		Retention:   retention,
		EventCount:  int(eventCount),
		EdgeCount:   int(edgeCount),
	}, nil
}

func ReadBestSegmentIndex(dir string) (SegmentIndex, error) {
	index, err := ReadSegmentIndexBinary(dir)
	if err == nil {
		return index, nil
	}
	return ReadSegmentIndex(dir)
}

func writeStringList(w *bufio.Writer, values []string) error {
	if err := writeU32(w, uint32(len(values))); err != nil {
		return err
	}
	for _, value := range values {
		if err := writeString(w, value); err != nil {
			return err
		}
	}
	return nil
}

func readStringList(r *bufio.Reader) ([]string, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	values := make([]string, 0, count)
	for range count {
		value, err := readString(r)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

func writeRetentionCounts(w *bufio.Writer, retention map[string]int) error {
	keys := make([]string, 0, len(retention))
	for key := range retention {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if err := writeU32(w, uint32(len(keys))); err != nil {
		return err
	}
	for _, key := range keys {
		if err := writeString(w, key); err != nil {
			return err
		}
		if err := writeU32(w, uint32(retention[key])); err != nil {
			return err
		}
	}
	return nil
}

func readRetentionCounts(r *bufio.Reader) (map[string]int, error) {
	count, err := readU32(r)
	if err != nil {
		return nil, err
	}
	retention := make(map[string]int, count)
	for range count {
		key, err := readString(r)
		if err != nil {
			return nil, err
		}
		value, err := readU32(r)
		if err != nil {
			return nil, err
		}
		retention[key] = int(value)
	}
	return retention, nil
}
