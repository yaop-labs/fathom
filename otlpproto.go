package fathom

import (
	"encoding/hex"
	"fmt"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func LoadOTLPTraceProtoBytes(data []byte) ([]EventAtom, error) {
	var req collectortracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	var events []EventAtom
	for _, resourceSpans := range req.GetResourceSpans() {
		resourceAttrs := protoAttrs(resourceSpans.GetResource().GetAttributes())
		service := serviceName(resourceAttrs)
		for _, scope := range resourceSpans.GetScopeSpans() {
			for _, span := range scope.GetSpans() {
				start := int64(span.GetStartTimeUnixNano())
				end := int64(span.GetEndTimeUnixNano())
				attrs := mergeAttrs(resourceAttrs, protoAttrs(span.GetAttributes()))
				if end > start {
					attrs["latency_ms"] = float64(end-start) / 1_000_000
				}
				events = append(events, EventAtom{
					EventID:       StableID("otlp-proto-span", protoHex(span.GetTraceId()), protoHex(span.GetSpanId())),
					TsStartNS:     start,
					TsEndNS:       &end,
					SignalKind:    SignalSpan,
					ServiceName:   service,
					TraceID:       protoHex(span.GetTraceId()),
					SpanID:        protoHex(span.GetSpanId()),
					ParentSpanID:  protoHex(span.GetParentSpanId()),
					OperationName: span.GetName(),
					StatusCode:    protoStatusCode(span.GetStatus().GetCode()),
					Attrs:         attrs,
				})
			}
		}
	}
	return events, nil
}

func LoadOTLPLogProtoBytes(data []byte) ([]EventAtom, error) {
	var req collectorlogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	var events []EventAtom
	for _, resourceLogs := range req.GetResourceLogs() {
		resourceAttrs := protoAttrs(resourceLogs.GetResource().GetAttributes())
		service := serviceName(resourceAttrs)
		for _, scope := range resourceLogs.GetScopeLogs() {
			for _, record := range scope.GetLogRecords() {
				severity := int(record.GetSeverityNumber())
				attrs := mergeAttrs(resourceAttrs, protoAttrs(record.GetAttributes()))
				if record.GetSeverityText() != "" {
					attrs["severity.text"] = record.GetSeverityText()
				}
				body := fmt.Sprint(protoAny(record.GetBody()))
				events = append(events, EventAtom{
					EventID:     StableID("otlp-proto-log", protoHex(record.GetTraceId()), protoHex(record.GetSpanId()), record.GetTimeUnixNano(), body),
					TsStartNS:   int64(record.GetTimeUnixNano()),
					SignalKind:  SignalLog,
					ServiceName: service,
					TraceID:     protoHex(record.GetTraceId()),
					SpanID:      protoHex(record.GetSpanId()),
					Severity:    &severity,
					Body:        body,
					Attrs:       attrs,
				})
			}
		}
	}
	return events, nil
}

func LoadOTLPMetricProtoBytes(data []byte) ([]EventAtom, error) {
	var req collectormetricspb.ExportMetricsServiceRequest
	if err := proto.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	var events []EventAtom
	for _, resourceMetrics := range req.GetResourceMetrics() {
		resourceAttrs := protoAttrs(resourceMetrics.GetResource().GetAttributes())
		service := serviceName(resourceAttrs)
		for _, scope := range resourceMetrics.GetScopeMetrics() {
			for _, metric := range scope.GetMetrics() {
				for _, point := range protoMetricPoints(metric) {
					value, ok := protoNumberPointValue(point)
					if !ok {
						continue
					}
					attrs := mergeAttrs(resourceAttrs, protoAttrs(point.GetAttributes()))
					if metric.GetUnit() != "" {
						attrs["unit"] = metric.GetUnit()
					}
					events = append(events, EventAtom{
						EventID:      StableID("otlp-proto-metric", metric.GetName(), point.GetTimeUnixNano(), attrs),
						TsStartNS:    int64(point.GetTimeUnixNano()),
						SignalKind:   SignalMetric,
						ServiceName:  service,
						MetricName:   metric.GetName(),
						NumericValue: &value,
						Attrs:        attrs,
					})
				}
			}
		}
	}
	return events, nil
}

func protoMetricPoints(metric *metricspb.Metric) []*metricspb.NumberDataPoint {
	switch data := metric.GetData().(type) {
	case *metricspb.Metric_Gauge:
		return data.Gauge.GetDataPoints()
	case *metricspb.Metric_Sum:
		return data.Sum.GetDataPoints()
	default:
		return nil
	}
}

func protoNumberPointValue(point *metricspb.NumberDataPoint) (float64, bool) {
	switch value := point.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return value.AsDouble, true
	case *metricspb.NumberDataPoint_AsInt:
		return float64(value.AsInt), true
	default:
		return 0, false
	}
}

func protoStatusCode(code tracepb.Status_StatusCode) string {
	switch code {
	case tracepb.Status_STATUS_CODE_ERROR:
		return "error"
	default:
		return "ok"
	}
}

func protoAttrs(attrs []*commonpb.KeyValue) map[string]any {
	out := map[string]any{}
	for _, attr := range attrs {
		out[attr.GetKey()] = protoAny(attr.GetValue())
	}
	return out
}

func protoAny(value *commonpb.AnyValue) any {
	if value == nil {
		return ""
	}
	switch v := value.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue
	case *commonpb.AnyValue_IntValue:
		return v.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return v.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(v.BytesValue)
	default:
		return fmt.Sprint(value)
	}
}

func protoHex(value []byte) string {
	if len(value) == 0 {
		return ""
	}
	return hex.EncodeToString(value)
}
