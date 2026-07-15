package fathom

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const compactIndexMagic = "CROS0IDX"

func WriteCompactFileIndexBinary(index CompactFileIndex, dir string) error {
	file, err := os.Create(filepath.Join(dir, "compact_file_index.bin"))
	if err != nil {
		return err
	}
	defer file.Close()

	w := bufio.NewWriter(file)
	if _, err := w.WriteString(compactIndexMagic); err != nil {
		return err
	}
	if err := writeU32(w, uint32(len(index.Events))); err != nil {
		return err
	}
	for _, event := range index.Events {
		if err := writeU32(w, uint32(event.Ordinal)); err != nil {
			return err
		}
		if err := writeI64(w, event.Offset); err != nil {
			return err
		}
		if err := writeI64(w, event.Length); err != nil {
			return err
		}
		if err := writeString(w, event.EventID); err != nil {
			return err
		}
		if err := writeString(w, event.TraceID); err != nil {
			return err
		}
		if err := writeString(w, event.Service); err != nil {
			return err
		}
		if err := writeI64(w, event.TsStartNS); err != nil {
			return err
		}
		if err := writeU8(w, retentionCode(event.Retention)); err != nil {
			return err
		}
		if err := writeBool(w, event.IsError); err != nil {
			return err
		}
	}
	return w.Flush()
}

func ReadCompactFileIndexBinary(dir string) (CompactFileIndex, error) {
	file, err := os.Open(filepath.Join(dir, "compact_file_index.bin"))
	if err != nil {
		return CompactFileIndex{}, err
	}
	defer file.Close()

	r := bufio.NewReader(file)
	magic := make([]byte, len(compactIndexMagic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return CompactFileIndex{}, err
	}
	if string(magic) != compactIndexMagic {
		return CompactFileIndex{}, fmt.Errorf("invalid compact index magic %q", string(magic))
	}
	count, err := readU32(r)
	if err != nil {
		return CompactFileIndex{}, err
	}
	index := CompactFileIndex{
		FormatVersion: "compact-cros-index-bin-v0",
		Events:        make([]CompactEventOffset, 0, count),
		ByTrace:       map[string][]int{},
		ByService:     map[string][]int{},
	}
	for range count {
		ordinal, err := readU32(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		offset, err := readI64(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		length, err := readI64(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		eventID, err := readString(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		traceID, err := readString(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		service, err := readString(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		ts, err := readI64(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		retentionRaw, err := readU8(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		isError, err := readBool(r)
		if err != nil {
			return CompactFileIndex{}, err
		}
		event := CompactEventOffset{
			Ordinal:   int(ordinal),
			Offset:    offset,
			Length:    length,
			EventID:   eventID,
			TraceID:   traceID,
			Service:   service,
			TsStartNS: ts,
			Retention: retentionFromCode(retentionRaw),
			IsError:   isError,
		}
		index.Events = append(index.Events, event)
		if traceID != "" {
			index.ByTrace[traceID] = append(index.ByTrace[traceID], event.Ordinal)
		}
		if service != "" {
			index.ByService[service] = append(index.ByService[service], event.Ordinal)
		}
		if event.IsError {
			index.ErrorOrdinals = append(index.ErrorOrdinals, event.Ordinal)
		}
	}
	return index, nil
}

func ReadBestCompactFileIndex(dir string) (CompactFileIndex, error) {
	index, err := ReadCompactFileIndexBinary(dir)
	if err == nil {
		return index, nil
	}
	return ReadCompactFileIndex(dir)
}
