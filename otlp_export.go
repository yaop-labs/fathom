package fathom

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
)

func WriteOTLPJSONFixture(events []EventAtom, path string) error {
	doc := otlpDocumentFromEvents(events)
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

func otlpDocumentFromEvents(events []EventAtom) otlpDocument {
	byService := map[string][]EventAtom{}
	for _, event := range events {
		byService[event.ServiceName] = append(byService[event.ServiceName], event)
	}
	services := make([]string, 0, len(byService))
	for service := range byService {
		services = append(services, service)
	}
	sort.Strings(services)

	doc := otlpDocument{}
	for _, service := range services {
		resource := otlpResource{Attributes: []otlpAttribute{{Key: "service.name", Value: otlpAnyValue{StringValue: service}}}}
		var spans []otlpSpan
		var logs []otlpLogRecord
		var points []otlpNumberDataPoint
		for _, event := range byService[service] {
			switch event.SignalKind {
			case SignalSpan:
				end := event.TsStartNS
				if event.TsEndNS != nil {
					end = *event.TsEndNS
				}
				spans = append(spans, otlpSpan{
					TraceID:           event.TraceID,
					SpanID:            event.SpanID,
					ParentSpanID:      event.ParentSpanID,
					Name:              event.OperationName,
					StartTimeUnixNano: strconv.FormatInt(event.TsStartNS, 10),
					EndTimeUnixNano:   strconv.FormatInt(end, 10),
					Attributes:        otlpAttributes(event.Attrs),
					Status:            otlpStatus{Code: otlpStatusCode(event.StatusCode)},
				})
			case SignalLog:
				severity := 0
				if event.Severity != nil {
					severity = *event.Severity
				}
				logs = append(logs, otlpLogRecord{
					TimeUnixNano:   strconv.FormatInt(event.TsStartNS, 10),
					TraceID:        event.TraceID,
					SpanID:         event.SpanID,
					SeverityText:   severityText(severity),
					SeverityNumber: severity,
					Body:           otlpAnyValue{StringValue: event.Body},
					Attributes:     otlpAttributes(event.Attrs),
				})
			case SignalMetric:
				value := 0.0
				if event.NumericValue != nil {
					value = *event.NumericValue
				}
				points = append(points, otlpNumberDataPoint{
					TimeUnixNano: strconv.FormatInt(event.TsStartNS, 10),
					AsDouble:     &value,
					Attributes:   otlpAttributes(event.Attrs),
				})
			}
		}
		if len(spans) > 0 {
			doc.ResourceSpans = append(doc.ResourceSpans, otlpResourceSpans{
				Resource:   resource,
				ScopeSpans: []otlpScopeSpans{{Spans: spans}},
			})
		}
		if len(logs) > 0 {
			doc.ResourceLogs = append(doc.ResourceLogs, otlpResourceLogs{
				Resource:  resource,
				ScopeLogs: []otlpScopeLogs{{LogRecords: logs}},
			})
		}
		if len(points) > 0 {
			doc.ResourceMetrics = append(doc.ResourceMetrics, otlpResourceMetrics{
				Resource: resource,
				ScopeMetrics: []otlpScopeMetrics{{
					Metrics: []otlpMetric{{
						Name:  "synthetic.event.value",
						Unit:  "1",
						Gauge: &otlpDataPoint{DataPoints: points},
					}},
				}},
			})
		}
	}
	return doc
}

func otlpAttributes(attrs map[string]any) []otlpAttribute {
	out := make([]otlpAttribute, 0, len(attrs))
	keys := make([]string, 0, len(attrs))
	for key := range attrs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		out = append(out, otlpAttribute{Key: key, Value: anyToOTLPValue(attrs[key])})
	}
	return out
}

func anyToOTLPValue(value any) otlpAnyValue {
	switch typed := value.(type) {
	case string:
		return otlpAnyValue{StringValue: typed}
	case int:
		raw := strconv.Itoa(typed)
		return otlpAnyValue{IntValue: &raw}
	case int64:
		raw := strconv.FormatInt(typed, 10)
		return otlpAnyValue{IntValue: &raw}
	case float64:
		return otlpAnyValue{DoubleValue: &typed}
	case bool:
		return otlpAnyValue{BoolValue: &typed}
	default:
		return otlpAnyValue{StringValue: fmt.Sprint(value)}
	}
}

func otlpStatusCode(status string) string {
	if status == "error" {
		return "STATUS_CODE_ERROR"
	}
	return "STATUS_CODE_OK"
}

func severityText(severity int) string {
	if severity >= 17 {
		return "ERROR"
	}
	return "INFO"
}
