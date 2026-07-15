package fathom

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/klauspost/compress/zstd"
)

type ObsbenchLogRecord struct {
	Seq     uint64            `json:"seq"`
	Service string            `json:"service"`
	Level   string            `json:"level"`
	Host    string            `json:"host"`
	Body    string            `json:"body"`
	Attrs   map[string]string `json:"attrs,omitempty"`
}

func LoadObsbenchLogDataset(path string, limit int) ([]EventAtom, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader, err := zstd.NewReader(file)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return readObsbenchLogDataset(reader, limit)
}

func readObsbenchLogDataset(r io.Reader, limit int) ([]EventAtom, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var events []EventAtom
	for scanner.Scan() {
		if limit > 0 && len(events) >= limit {
			break
		}
		var record ObsbenchLogRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return nil, fmt.Errorf("obsbench log record: %w", err)
		}
		events = append(events, obsbenchRecordToEvent(record))
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return events, nil
}

func obsbenchRecordToEvent(record ObsbenchLogRecord) EventAtom {
	severity := severityFromLevel(record.Level)
	attrs := map[string]any{
		"seq":   float64(record.Seq),
		"level": record.Level,
		"host":  record.Host,
	}
	for key, value := range record.Attrs {
		attrs[key] = value
	}
	return EventAtom{
		EventID:     StableID("obsbench-log", record.Seq, record.Service, record.Level, record.Body),
		TsStartNS:   baseTS + int64(record.Seq)*1_000_000,
		SignalKind:  SignalLog,
		ServiceName: record.Service,
		Severity:    &severity,
		Body:        record.Body,
		Attrs:       attrs,
	}
}

func severityFromLevel(level string) int {
	switch level {
	case "TRACE":
		return 1
	case "DEBUG":
		return 5
	case "INFO":
		return 9
	case "WARN":
		return 13
	case "ERROR":
		return 17
	case "FATAL":
		return 21
	default:
		return 0
	}
}
