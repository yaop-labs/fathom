package fathom

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
)

type otlpDocument struct {
	ResourceSpans   []otlpResourceSpans   `json:"resourceSpans"`
	ResourceLogs    []otlpResourceLogs    `json:"resourceLogs"`
	ResourceMetrics []otlpResourceMetrics `json:"resourceMetrics"`
}

type otlpResourceSpans struct {
	Resource   otlpResource     `json:"resource"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}

type otlpScopeSpans struct {
	Spans []otlpSpan `json:"spans"`
}

type otlpSpan struct {
	TraceID           string          `json:"traceId"`
	SpanID            string          `json:"spanId"`
	ParentSpanID      string          `json:"parentSpanId"`
	Name              string          `json:"name"`
	StartTimeUnixNano string          `json:"startTimeUnixNano"`
	EndTimeUnixNano   string          `json:"endTimeUnixNano"`
	Attributes        []otlpAttribute `json:"attributes"`
	Status            otlpStatus      `json:"status"`
}

type otlpStatus struct {
	Code string `json:"code"`
}

type otlpResourceLogs struct {
	Resource  otlpResource    `json:"resource"`
	ScopeLogs []otlpScopeLogs `json:"scopeLogs"`
}

type otlpScopeLogs struct {
	LogRecords []otlpLogRecord `json:"logRecords"`
}

type otlpLogRecord struct {
	TimeUnixNano   string          `json:"timeUnixNano"`
	TraceID        string          `json:"traceId"`
	SpanID         string          `json:"spanId"`
	SeverityText   string          `json:"severityText"`
	SeverityNumber int             `json:"severityNumber"`
	Body           otlpAnyValue    `json:"body"`
	Attributes     []otlpAttribute `json:"attributes"`
}

type otlpResourceMetrics struct {
	Resource     otlpResource       `json:"resource"`
	ScopeMetrics []otlpScopeMetrics `json:"scopeMetrics"`
}

type otlpScopeMetrics struct {
	Metrics []otlpMetric `json:"metrics"`
}

type otlpMetric struct {
	Name  string         `json:"name"`
	Unit  string         `json:"unit"`
	Gauge *otlpDataPoint `json:"gauge"`
	Sum   *otlpDataPoint `json:"sum"`
}

type otlpDataPoint struct {
	DataPoints []otlpNumberDataPoint `json:"dataPoints"`
}

type otlpNumberDataPoint struct {
	TimeUnixNano string          `json:"timeUnixNano"`
	AsDouble     *float64        `json:"asDouble"`
	AsInt        *string         `json:"asInt"`
	Attributes   []otlpAttribute `json:"attributes"`
}

type otlpResource struct {
	Attributes []otlpAttribute `json:"attributes"`
}

type otlpAttribute struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue string   `json:"stringValue"`
	IntValue    *string  `json:"intValue"`
	DoubleValue *float64 `json:"doubleValue"`
	BoolValue   *bool    `json:"boolValue"`
}

func LoadOTLPJSON(path string) ([]EventAtom, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return LoadOTLPJSONBytes(data)
}

func LoadOTLPJSONBytes(data []byte) ([]EventAtom, error) {
	var doc otlpDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return doc.eventAtoms()
}

func (doc otlpDocument) eventAtoms() ([]EventAtom, error) {
	var events []EventAtom
	for _, resourceSpans := range doc.ResourceSpans {
		resourceAttrs := attrsFromOTLP(resourceSpans.Resource.Attributes)
		service := serviceName(resourceAttrs)
		for _, scope := range resourceSpans.ScopeSpans {
			for _, span := range scope.Spans {
				start, err := parseNano(span.StartTimeUnixNano)
				if err != nil {
					return nil, fmt.Errorf("span %s start: %w", span.SpanID, err)
				}
				end, err := parseNano(span.EndTimeUnixNano)
				if err != nil {
					return nil, fmt.Errorf("span %s end: %w", span.SpanID, err)
				}
				attrs := mergeAttrs(resourceAttrs, attrsFromOTLP(span.Attributes))
				if end > start {
					attrs["latency_ms"] = float64(end-start) / 1_000_000
				}
				events = append(events, EventAtom{
					EventID:       StableID("otlp-span", span.TraceID, span.SpanID),
					TsStartNS:     start,
					TsEndNS:       &end,
					SignalKind:    SignalSpan,
					ServiceName:   service,
					TraceID:       span.TraceID,
					SpanID:        span.SpanID,
					ParentSpanID:  span.ParentSpanID,
					OperationName: span.Name,
					StatusCode:    statusCode(span.Status.Code),
					Attrs:         attrs,
				})
			}
		}
	}

	for _, resourceLogs := range doc.ResourceLogs {
		resourceAttrs := attrsFromOTLP(resourceLogs.Resource.Attributes)
		service := serviceName(resourceAttrs)
		for _, scope := range resourceLogs.ScopeLogs {
			for _, record := range scope.LogRecords {
				ts, err := parseNano(record.TimeUnixNano)
				if err != nil {
					return nil, fmt.Errorf("log %s/%s time: %w", record.TraceID, record.SpanID, err)
				}
				severity := record.SeverityNumber
				attrs := mergeAttrs(resourceAttrs, attrsFromOTLP(record.Attributes))
				if record.SeverityText != "" {
					attrs["severity.text"] = record.SeverityText
				}
				events = append(events, EventAtom{
					EventID:     StableID("otlp-log", record.TraceID, record.SpanID, ts, record.Body.value()),
					TsStartNS:   ts,
					SignalKind:  SignalLog,
					ServiceName: service,
					TraceID:     record.TraceID,
					SpanID:      record.SpanID,
					Severity:    &severity,
					Body:        fmt.Sprint(record.Body.value()),
					Attrs:       attrs,
				})
			}
		}
	}

	for _, resourceMetrics := range doc.ResourceMetrics {
		resourceAttrs := attrsFromOTLP(resourceMetrics.Resource.Attributes)
		service := serviceName(resourceAttrs)
		for _, scope := range resourceMetrics.ScopeMetrics {
			for _, metric := range scope.Metrics {
				points := metricPoints(metric)
				for _, point := range points {
					ts, err := parseNano(point.TimeUnixNano)
					if err != nil {
						return nil, fmt.Errorf("metric %s time: %w", metric.Name, err)
					}
					value, ok := numberPointValue(point)
					if !ok {
						continue
					}
					attrs := mergeAttrs(resourceAttrs, attrsFromOTLP(point.Attributes))
					if metric.Unit != "" {
						attrs["unit"] = metric.Unit
					}
					events = append(events, EventAtom{
						EventID:      StableID("otlp-metric", metric.Name, ts, attrs),
						TsStartNS:    ts,
						SignalKind:   SignalMetric,
						ServiceName:  service,
						MetricName:   metric.Name,
						NumericValue: &value,
						Attrs:        attrs,
					})
				}
			}
		}
	}

	return events, nil
}

func metricPoints(metric otlpMetric) []otlpNumberDataPoint {
	if metric.Gauge != nil {
		return metric.Gauge.DataPoints
	}
	if metric.Sum != nil {
		return metric.Sum.DataPoints
	}
	return nil
}

func numberPointValue(point otlpNumberDataPoint) (float64, bool) {
	if point.AsDouble != nil {
		return *point.AsDouble, true
	}
	if point.AsInt != nil {
		v, err := strconv.ParseFloat(*point.AsInt, 64)
		return v, err == nil
	}
	return 0, false
}

func attrsFromOTLP(attrs []otlpAttribute) map[string]any {
	out := map[string]any{}
	for _, attr := range attrs {
		out[attr.Key] = attr.Value.value()
	}
	return out
}

func (v otlpAnyValue) value() any {
	switch {
	case v.StringValue != "":
		return v.StringValue
	case v.IntValue != nil:
		if parsed, err := strconv.ParseInt(*v.IntValue, 10, 64); err == nil {
			return parsed
		}
		return *v.IntValue
	case v.DoubleValue != nil:
		return *v.DoubleValue
	case v.BoolValue != nil:
		return *v.BoolValue
	default:
		return ""
	}
}

func mergeAttrs(left, right map[string]any) map[string]any {
	out := make(map[string]any, len(left)+len(right))
	for k, v := range left {
		out[k] = v
	}
	for k, v := range right {
		out[k] = v
	}
	return out
}

func serviceName(attrs map[string]any) string {
	if value, ok := attrs["service.name"]; ok && fmt.Sprint(value) != "" {
		return fmt.Sprint(value)
	}
	return "unknown_service"
}

func statusCode(code string) string {
	switch code {
	case "STATUS_CODE_ERROR", "ERROR", "2":
		return "error"
	default:
		return "ok"
	}
}

func parseNano(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	return strconv.ParseInt(raw, 10, 64)
}
