package fathom

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func WriteCompactFileIndex(index CompactFileIndex, dir string) error {
	data, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(filepath.Join(dir, "compact_file_index.json"), data, 0o644)
}

func ReadCompactFileIndex(dir string) (CompactFileIndex, error) {
	data, err := os.ReadFile(filepath.Join(dir, "compact_file_index.json"))
	if err != nil {
		return CompactFileIndex{}, err
	}
	var index CompactFileIndex
	if err := json.Unmarshal(data, &index); err != nil {
		return CompactFileIndex{}, err
	}
	return index, nil
}

func ReadCompactTraceByID(path string, index CompactFileIndex, traceID string) ([]EventAtom, error) {
	return readCompactEventsByOrdinals(path, index, index.ByTrace[traceID])
}

func ReadCompactServiceEvents(path string, index CompactFileIndex, service string) ([]EventAtom, error) {
	return readCompactEventsByOrdinals(path, index, index.ByService[service])
}

func ReadCompactErrorEvents(path string, index CompactFileIndex) ([]EventAtom, error) {
	return readCompactEventsByOrdinals(path, index, index.ErrorOrdinals)
}

func CompactIndexBytesForOrdinals(index CompactFileIndex, ordinals []int) int64 {
	var bytes int64
	for _, ordinal := range ordinals {
		if ordinal < 0 || ordinal >= len(index.Events) {
			continue
		}
		bytes += index.Events[ordinal].Length
	}
	return bytes
}

func readCompactEventsByOrdinals(path string, index CompactFileIndex, ordinals []int) ([]EventAtom, error) {
	header, err := readCompactHeader(path)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var out []EventAtom
	for _, ordinal := range ordinals {
		if ordinal < 0 || ordinal >= len(index.Events) {
			continue
		}
		eventOffset := index.Events[ordinal]
		if _, err := file.Seek(eventOffset.Offset, io.SeekStart); err != nil {
			return nil, err
		}
		reader := bufio.NewReader(io.LimitReader(file, eventOffset.Length))
		retained, err := readRetainedEventRecord(reader, header.strings, header.motifs)
		if err != nil {
			return nil, fmt.Errorf("read event ordinal %d: %w", eventOffset.Ordinal, err)
		}
		out = append(out, retained.Event)
	}
	return sortEventsByTime(out), nil
}

type compactHeader struct {
	strings []string
	motifs  []Motif
}

func readCompactHeader(path string) (compactHeader, error) {
	file, err := os.Open(path)
	if err != nil {
		return compactHeader{}, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	magic := make([]byte, len(compactMagic))
	if _, err := io.ReadFull(reader, magic); err != nil {
		return compactHeader{}, err
	}
	if string(magic) != compactMagic {
		return compactHeader{}, fmt.Errorf("invalid compact CROS magic %q", string(magic))
	}
	strings, err := readStringTable(reader)
	if err != nil {
		return compactHeader{}, err
	}
	motifs, err := readMotifs(reader, strings)
	if err != nil {
		return compactHeader{}, err
	}
	return compactHeader{strings: strings, motifs: motifs}, nil
}
