package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

type summary struct {
	Traces         int    `json:"traces"`
	Spans          int    `json:"spans"`
	Metrics        int    `json:"metrics"`
	Logs           int    `json:"logs"`
	ErrorTraces    int    `json:"error_traces"`
	SlowTraces     int    `json:"slow_traces"`
	Batches        int    `json:"batches"`
	Seed           uint64 `json:"seed"`
	TraceEndpoint  string `json:"trace_endpoint"`
	MetricEndpoint string `json:"metric_endpoint"`
	LogEndpoint    string `json:"log_endpoint"`
	TargetService  string `json:"target_service"`
	MetricName     string `json:"metric_name"`
}

type traceCase struct {
	Index       int
	TraceID     []byte
	RootSpanID  []byte
	LatencyMS   float64
	Error       bool
	Slow        bool
	Cause       string
	TimestampNS uint64
}

func main() {
	traceEndpoint := flag.String("traces", "http://127.0.0.1:14318/v1/traces", "Coral OTLP HTTP trace endpoint")
	metricEndpoint := flag.String("metrics", "http://127.0.0.1:14318/v1/metrics", "Coral OTLP HTTP metric endpoint")
	logEndpoint := flag.String("logs", "http://127.0.0.1:14318/v1/logs", "Coral OTLP HTTP log endpoint")
	traces := flag.Int("trace-count", 2000, "number of traces to replay")
	spansPerTrace := flag.Int("spans-per-trace", 8, "spans per trace")
	batchSize := flag.Int("batch-size", 100, "traces per OTLP batch")
	seed := flag.Uint64("seed", 8801, "deterministic replay seed")
	out := flag.String("out", "", "optional summary JSON path")
	flag.Parse()

	if *traces <= 0 || *spansPerTrace <= 0 || *batchSize <= 0 {
		fmt.Fprintln(os.Stderr, "trace-count, spans-per-trace, and batch-size must be positive")
		os.Exit(2)
	}

	rng := rand.New(rand.NewPCG(*seed, *seed^0x9e3779b97f4a7c15))
	cases := make([]traceCase, 0, *traces)
	baseNS := uint64(1_800_000_000_000_000_000)
	var slow, errors int
	for i := 0; i < *traces; i++ {
		errTrace := i%17 == 0 || rng.IntN(100) < 3
		slowTrace := i%11 == 0 || errTrace
		cause := "normal"
		latency := 65 + rng.Float64()*40
		if slowTrace {
			cause = "payment"
			latency = 420 + rng.Float64()*240
			slow++
		}
		if errTrace {
			cause = "payment-timeout"
			latency += 180 + rng.Float64()*160
			errors++
		}
		traceID := makeTraceID(*seed, i)
		rootSpanID := makeSpanID(*seed, i, 0)
		cases = append(cases, traceCase{
			Index:       i,
			TraceID:     traceID,
			RootSpanID:  rootSpanID,
			LatencyMS:   latency,
			Error:       errTrace,
			Slow:        slowTrace,
			Cause:       cause,
			TimestampNS: baseNS + uint64(i)*uint64(25*time.Millisecond),
		})
	}

	var batches int
	var totalSpans, totalMetrics, totalLogs int
	for start := 0; start < len(cases); start += *batchSize {
		end := start + *batchSize
		if end > len(cases) {
			end = len(cases)
		}
		batch := cases[start:end]
		traceReq, spans := traceRequest(batch, *spansPerTrace)
		metricReq, metrics := metricRequest(batch)
		logReq, logs := logRequest(batch)
		if err := postProto(*traceEndpoint, traceReq); err != nil {
			fatalf("post traces batch %d: %v", batches, err)
		}
		if err := postProto(*metricEndpoint, metricReq); err != nil {
			fatalf("post metrics batch %d: %v", batches, err)
		}
		if logs > 0 {
			if err := postProto(*logEndpoint, logReq); err != nil {
				fatalf("post logs batch %d: %v", batches, err)
			}
		}
		batches++
		totalSpans += spans
		totalMetrics += metrics
		totalLogs += logs
	}

	report := summary{
		Traces:         *traces,
		Spans:          totalSpans,
		Metrics:        totalMetrics,
		Logs:           totalLogs,
		ErrorTraces:    errors,
		SlowTraces:     slow,
		Batches:        batches,
		Seed:           *seed,
		TraceEndpoint:  *traceEndpoint,
		MetricEndpoint: *metricEndpoint,
		LogEndpoint:    *logEndpoint,
		TargetService:  "checkout",
		MetricName:     "latency_p99",
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fatalf("summary json: %v", err)
	}
	if *out != "" {
		if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
			fatalf("write summary: %v", err)
		}
	}
	fmt.Println(string(data))
}

func traceRequest(cases []traceCase, spansPerTrace int) (*coltracepb.ExportTraceServiceRequest, int) {
	services := map[string]*tracepb.ResourceSpans{}
	order := []string{"checkout", "payment", "inventory", "shipping", "database"}
	for _, service := range order {
		services[service] = &tracepb.ResourceSpans{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				stringKV("service.name", service),
				stringKV("deployment.environment", "coral-gate"),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{Scope: &commonpb.InstrumentationScope{Name: "coral-replay"}}},
		}
	}
	for _, tc := range cases {
		rootEnd := tc.TimestampNS + uint64(tc.LatencyMS*1_000_000)
		services["checkout"].ScopeSpans[0].Spans = append(services["checkout"].ScopeSpans[0].Spans, &tracepb.Span{
			TraceId:           tc.TraceID,
			SpanId:            tc.RootSpanID,
			Name:              "GET /checkout",
			Kind:              tracepb.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: tc.TimestampNS,
			EndTimeUnixNano:   rootEnd,
			Status:            status(tc.Error),
			Attributes: []*commonpb.KeyValue{
				stringKV("http.method", "GET"),
				stringKV("http.route", "/checkout"),
				stringKV("cros.cause", tc.Cause),
				doubleKV("latency_ms", tc.LatencyMS),
			},
		})
		parent := tc.RootSpanID
		for j := 1; j < spansPerTrace; j++ {
			service := order[1+(j-1)%(len(order)-1)]
			spanID := makeSpanID(0xdecafbad, tc.Index, j)
			start := tc.TimestampNS + uint64(j)*uint64(2*time.Millisecond)
			dur := 8 + float64((tc.Index+j)%7)*3
			name := operationName(service, j)
			errSpan := tc.Error && service == "payment" && j%4 == 1
			if tc.Slow && service == "payment" {
				dur += 180 + float64((tc.Index+j)%11)*9
				name = "POST /charge"
			}
			services[service].ScopeSpans[0].Spans = append(services[service].ScopeSpans[0].Spans, &tracepb.Span{
				TraceId:           tc.TraceID,
				SpanId:            spanID,
				ParentSpanId:      parent,
				Name:              name,
				Kind:              tracepb.Span_SPAN_KIND_CLIENT,
				StartTimeUnixNano: start,
				EndTimeUnixNano:   start + uint64(dur*1_000_000),
				Status:            status(errSpan),
				Attributes: []*commonpb.KeyValue{
					stringKV("component", service),
					stringKV("cros.cause", tc.Cause),
				},
			})
			parent = spanID
		}
	}
	req := &coltracepb.ExportTraceServiceRequest{}
	var count int
	for _, service := range order {
		rs := services[service]
		if len(rs.ScopeSpans[0].Spans) == 0 {
			continue
		}
		count += len(rs.ScopeSpans[0].Spans)
		req.ResourceSpans = append(req.ResourceSpans, rs)
	}
	return req, count
}

func metricRequest(cases []traceCase) (*colmetricspb.ExportMetricsServiceRequest, int) {
	points := make([]*metricspb.NumberDataPoint, 0, len(cases))
	for _, tc := range cases {
		points = append(points, &metricspb.NumberDataPoint{
			TimeUnixNano: tc.TimestampNS,
			Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: tc.LatencyMS},
			Attributes: []*commonpb.KeyValue{
				stringKV("route", "/checkout"),
				stringKV("trace.id", hex.EncodeToString(tc.TraceID)),
				stringKV("slow", fmt.Sprint(tc.Slow)),
			},
		})
	}
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			stringKV("service.name", "checkout"),
			stringKV("deployment.environment", "coral-gate"),
		}},
		ScopeMetrics: []*metricspb.ScopeMetrics{{Scope: &commonpb.InstrumentationScope{Name: "coral-replay"}, Metrics: []*metricspb.Metric{{
			Name: "latency_p99",
			Unit: "ms",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}},
		}}}},
	}}}, len(points)
}

func logRequest(cases []traceCase) (*collogspb.ExportLogsServiceRequest, int) {
	records := make([]*logspb.LogRecord, 0, len(cases)/5)
	for _, tc := range cases {
		if !tc.Error && !tc.Slow {
			continue
		}
		severity := logspb.SeverityNumber_SEVERITY_NUMBER_WARN
		text := "WARN"
		body := fmt.Sprintf("slow checkout trace=%s latency_ms=%.1f cause=%s", hex.EncodeToString(tc.TraceID), tc.LatencyMS, tc.Cause)
		if tc.Error {
			severity = logspb.SeverityNumber_SEVERITY_NUMBER_ERROR
			text = "ERROR"
			body = fmt.Sprintf("payment timeout trace=%s order_id=%d latency_ms=%.1f", hex.EncodeToString(tc.TraceID), 100000+tc.Index, tc.LatencyMS)
		}
		records = append(records, &logspb.LogRecord{
			TimeUnixNano:         tc.TimestampNS + uint64(5*time.Millisecond),
			TraceId:              tc.TraceID,
			SpanId:               tc.RootSpanID,
			SeverityNumber:       severity,
			SeverityText:         text,
			Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
			Attributes:           []*commonpb.KeyValue{stringKV("cros.cause", tc.Cause)},
			ObservedTimeUnixNano: tc.TimestampNS + uint64(6*time.Millisecond),
		})
	}
	return &collogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			stringKV("service.name", "checkout"),
			stringKV("deployment.environment", "coral-gate"),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{Scope: &commonpb.InstrumentationScope{Name: "coral-replay"}, LogRecords: records}},
	}}}, len(records)
}

func postProto(url string, msg proto.Message) error {
	body, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func makeTraceID(seed uint64, i int) []byte {
	out := make([]byte, 16)
	binary.BigEndian.PutUint64(out[:8], seed)
	binary.BigEndian.PutUint64(out[8:], uint64(i)+1)
	return out
}

func makeSpanID(seed uint64, traceIndex, spanIndex int) []byte {
	out := make([]byte, 8)
	value := seed ^ (uint64(traceIndex+1) * 0x9e3779b185ebca87) ^ uint64(spanIndex+1)
	binary.BigEndian.PutUint64(out, value)
	return out
}

func operationName(service string, ordinal int) string {
	switch service {
	case "payment":
		return "POST /charge"
	case "inventory":
		return "GET /stock"
	case "shipping":
		return "POST /quote"
	case "database":
		return "SELECT cart"
	default:
		return fmt.Sprintf("op-%d", ordinal)
	}
}

func status(errorStatus bool) *tracepb.Status {
	if errorStatus {
		return &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "replay injected error"}
	}
	return &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK}
}

func stringKV(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func doubleKV(k string, v float64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: v}}}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
