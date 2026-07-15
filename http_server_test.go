package fathom

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	collectorlogpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestHTTPServerIngestsOTLPAndExplains(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	server := httptest.NewServer(NewHTTPHandler(engine))
	defer server.Close()

	body, err := os.ReadFile(filepath.Join("fixtures", "otlp-mini.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	resp, err := http.Post(server.URL+"/v1/otlp-json?segment_id=http-fixture", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post otlp: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected accepted ingest, got %s", resp.Status)
	}

	recallResp, err := http.Get(server.URL + "/explain-recall?service=checkout&metric=latency_p99&limit=2")
	if err != nil {
		t.Fatalf("get explain recall: %v", err)
	}
	defer recallResp.Body.Close()
	if recallResp.StatusCode != http.StatusOK {
		t.Fatalf("expected ok explain recall, got %s", recallResp.Status)
	}
	var report ExplainRecallReport
	if err := json.NewDecoder(recallResp.Body).Decode(&report); err != nil {
		t.Fatalf("decode explain recall: %v", err)
	}
	if report.FullRecordsRead == 0 || report.SlowTraceRecall != 1 {
		t.Fatalf("unexpected recall report: %+v", report)
	}
}

func TestHTTPServerRejectsInvalidDegradationFilter(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/explain?service=checkout&ranking=degradation", nil)
	NewHTTPHandler(engine).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("degradation without start_ns must return 400, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func TestHTTPServerIngestsEventAtoms(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	server := httptest.NewServer(NewHTTPHandler(engine))
	defer server.Close()

	payload := eventAtomBatchRequest{
		SegmentID: "events-fixture",
		Events:    SyntheticEvents(80, 909),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal events: %v", err)
	}
	resp, err := http.Post(server.URL+"/v1/events-json", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post events: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected accepted ingest, got %s", resp.Status)
	}
	stats, err := engine.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.SegmentCount != 1 || stats.EventCount == 0 {
		t.Fatalf("unexpected stats after event ingest: %+v", stats)
	}

	readinessResp, err := http.Get(server.URL + "/readiness?service=payment&metric=latency_p99&limit=3")
	if err != nil {
		t.Fatalf("get readiness: %v", err)
	}
	defer readinessResp.Body.Close()
	if readinessResp.StatusCode != http.StatusOK {
		t.Fatalf("expected ok readiness, got %s", readinessResp.Status)
	}
}

func TestHTTPServerAcceptsOTLPStyleJSONPaths(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	server := httptest.NewServer(NewHTTPHandler(engine))
	defer server.Close()

	body, err := os.ReadFile(filepath.Join("fixtures", "otlp-mini.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	resp, err := http.Post(server.URL+"/v1/traces?segment_id=traces-fixture", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post traces: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected accepted traces ingest, got %s", resp.Status)
	}
}

func TestHTTPServerAcceptsOTLPTraceProto(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	server := httptest.NewServer(NewHTTPHandler(engine))
	defer server.Close()

	req := &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				stringKV("service.name", "checkout"),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
					SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
					Name:              "POST /checkout",
					StartTimeUnixNano: 1700000000000000000,
					EndTimeUnixNano:   1700000000120000000,
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR},
				}},
			}},
		}},
	}
	body, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal proto: %v", err)
	}
	httpReq, err := http.NewRequest(http.MethodPost, server.URL+"/v1/traces?segment_id=trace-proto", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("post trace proto: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected accepted trace proto, got %s", resp.Status)
	}
	stats, err := engine.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.EventCount != 1 {
		t.Fatalf("expected one proto span event, got %+v", stats)
	}
}

func TestHTTPServerAcceptsOTLPMetricProto(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	server := httptest.NewServer(NewHTTPHandler(engine))
	defer server.Close()

	req := &collectormetricpb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricpb.ResourceMetrics{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				stringKV("service.name", "checkout"),
			}},
			ScopeMetrics: []*metricpb.ScopeMetrics{{
				Metrics: []*metricpb.Metric{{
					Name: "request.duration",
					Unit: "ms",
					Data: &metricpb.Metric_Gauge{Gauge: &metricpb.Gauge{
						DataPoints: []*metricpb.NumberDataPoint{{
							TimeUnixNano: 1700000000000000000,
							Value:        &metricpb.NumberDataPoint_AsDouble{AsDouble: 123.4},
							Attributes:   []*commonpb.KeyValue{stringKV("operation", "POST /checkout")},
						}},
					}},
				}},
			}},
		}},
	}
	body, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal metric proto: %v", err)
	}
	httpReq, err := http.NewRequest(http.MethodPost, server.URL+"/v1/metrics?segment_id=metric-proto", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("post metric proto: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected accepted metric proto, got %s", resp.Status)
	}
	stats, err := engine.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.EventCount != 1 {
		t.Fatalf("expected one proto metric event, got %+v", stats)
	}
}

func TestHTTPServerAcceptsOTLPLogProto(t *testing.T) {
	engine, err := OpenEngine(t.TempDir())
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	server := httptest.NewServer(NewHTTPHandler(engine))
	defer server.Close()

	req := &collectorlogpb.ExportLogsServiceRequest{
		ResourceLogs: []*logpb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				stringKV("service.name", "checkout"),
			}},
			ScopeLogs: []*logpb.ScopeLogs{{
				LogRecords: []*logpb.LogRecord{{
					TimeUnixNano:   1700000000000000000,
					TraceId:        []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
					SpanId:         []byte{1, 2, 3, 4, 5, 6, 7, 8},
					SeverityNumber: logpb.SeverityNumber_SEVERITY_NUMBER_ERROR,
					SeverityText:   "ERROR",
					Body: &commonpb.AnyValue{
						Value: &commonpb.AnyValue_StringValue{StringValue: "payment provider timeout"},
					},
				}},
			}},
		}},
	}
	body, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal log proto: %v", err)
	}
	httpReq, err := http.NewRequest(http.MethodPost, server.URL+"/v1/logs?segment_id=log-proto", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("post log proto: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected accepted log proto, got %s", resp.Status)
	}
	stats, err := engine.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.EventCount != 1 {
		t.Fatalf("expected one proto log event, got %+v", stats)
	}
}

func TestIsJSONRequestDoesNotSniffProtobufAsJSON(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader([]byte{0x0a, '{', 0x01}))
	req.Header.Set("Content-Type", "application/x-protobuf")
	if isJSONRequest(req, []byte{0x0a, '{', 0x01}) {
		t.Fatal("protobuf payload with JSON-looking length byte was sniffed as JSON")
	}
}

func stringKV(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key: key,
		Value: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: value},
		},
	}
}
