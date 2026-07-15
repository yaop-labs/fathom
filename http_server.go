package fathom

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type HTTPServer struct {
	Engine *Engine
}

func NewHTTPHandler(engine *Engine) http.Handler {
	server := &HTTPServer{Engine: engine}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", server.healthz)
	mux.HandleFunc("GET /stats", server.stats)
	mux.HandleFunc("POST /v1/otlp-json", server.ingestOTLPJSON)
	mux.HandleFunc("POST /v1/traces", server.ingestOTLPTraces)
	mux.HandleFunc("POST /v1/logs", server.ingestOTLPLogs)
	mux.HandleFunc("POST /v1/metrics", server.ingestOTLPMetrics)
	mux.HandleFunc("POST /v1/events-json", server.ingestEventsJSON)
	mux.HandleFunc("GET /explain", server.explain)
	mux.HandleFunc("GET /explain-recall", server.explainRecall)
	mux.HandleFunc("GET /readiness", server.readiness)
	mux.HandleFunc("GET /log-corpus-gate", server.logCorpusGate)
	return mux
}

func ServeHTTP(root, addr string) error {
	engine, err := OpenEngine(root)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr:              addr,
		Handler:           NewHTTPHandler(engine),
		ReadHeaderTimeout: 5 * time.Second,
	}
	return server.ListenAndServe()
}

func (s *HTTPServer) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSONResponse(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *HTTPServer) stats(w http.ResponseWriter, _ *http.Request) {
	stats, err := s.Engine.Stats()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusOK, stats)
}

func (s *HTTPServer) ingestOTLPJSON(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	events, err := LoadOTLPJSONBytes(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	segmentID := r.URL.Query().Get("segment_id")
	if segmentID == "" {
		segmentID = StableID("http-segment", time.Now().UTC().UnixNano(), len(events))
	}
	entry, err := s.Engine.IngestEvents(segmentID, events, DefaultEncodeOptions())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusAccepted, entry)
}

func (s *HTTPServer) ingestOTLPTraces(w http.ResponseWriter, r *http.Request) {
	s.ingestOTLPPayload(w, r, LoadOTLPTraceProtoBytes)
}

func (s *HTTPServer) ingestOTLPLogs(w http.ResponseWriter, r *http.Request) {
	s.ingestOTLPPayload(w, r, LoadOTLPLogProtoBytes)
}

func (s *HTTPServer) ingestOTLPMetrics(w http.ResponseWriter, r *http.Request) {
	s.ingestOTLPPayload(w, r, LoadOTLPMetricProtoBytes)
}

func (s *HTTPServer) ingestOTLPPayload(w http.ResponseWriter, r *http.Request, protoLoader func([]byte) ([]EventAtom, error)) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var events []EventAtom
	if isJSONRequest(r, body) {
		events, err = LoadOTLPJSONBytes(body)
	} else {
		events, err = protoLoader(body)
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	entry, err := s.ingestEvents(r, events)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusAccepted, entry)
}

type eventAtomBatchRequest struct {
	SegmentID string      `json:"segment_id,omitempty"`
	Events    []EventAtom `json:"events"`
}

func (s *HTTPServer) ingestEventsJSON(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var batch eventAtomBatchRequest
	if err := json.Unmarshal(body, &batch); err != nil || len(batch.Events) == 0 {
		var events []EventAtom
		if arrayErr := json.Unmarshal(body, &events); arrayErr != nil {
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			writeError(w, http.StatusBadRequest, arrayErr)
			return
		}
		batch.Events = events
	}
	if len(batch.Events) == 0 {
		writeError(w, http.StatusBadRequest, fmt.Errorf("events batch is empty"))
		return
	}
	segmentID := valueOrDefault(r.URL.Query().Get("segment_id"), batch.SegmentID)
	if segmentID == "" {
		segmentID = StableID("event-batch", time.Now().UTC().UnixNano(), len(batch.Events))
	}
	entry, err := s.Engine.IngestEvents(segmentID, batch.Events, DefaultEncodeOptions())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusAccepted, entry)
}

func (s *HTTPServer) ingestEvents(r *http.Request, events []EventAtom) (CatalogEntry, error) {
	if len(events) == 0 {
		return CatalogEntry{}, fmt.Errorf("no events decoded")
	}
	segmentID := r.URL.Query().Get("segment_id")
	if segmentID == "" {
		segmentID = StableID("http-segment", time.Now().UTC().UnixNano(), len(events))
	}
	return s.Engine.IngestEvents(segmentID, events, DefaultEncodeOptions())
}

func (s *HTTPServer) explain(w http.ResponseWriter, r *http.Request) {
	filter := explainFilterFromRequest(r)
	if err := validateExplainFilter(filter); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	bundle, err := s.Engine.Explain(filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusOK, bundle)
}

func (s *HTTPServer) explainRecall(w http.ResponseWriter, r *http.Request) {
	filter := explainFilterFromRequest(r)
	if err := validateExplainFilter(filter); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	report, err := s.Engine.ExplainRecall(filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusOK, report)
}

func (s *HTTPServer) readiness(w http.ResponseWriter, r *http.Request) {
	filter := explainFilterFromRequest(r)
	if err := validateExplainFilter(filter); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	report, err := s.Engine.Readiness(filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusOK, report)
}

func (s *HTTPServer) logCorpusGate(w http.ResponseWriter, _ *http.Request) {
	report, err := s.Engine.ExternalLogGate()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSONResponse(w, http.StatusOK, report)
}

func explainFilterFromRequest(r *http.Request) ExplainFilter {
	query := r.URL.Query()
	return ExplainFilter{
		Service:    query.Get("service"),
		MetricName: query.Get("metric"),
		StartNS:    parseInt64Query(query.Get("start_ns")),
		EndNS:      parseInt64Query(query.Get("end_ns")),
		Limit:      int(parseInt64Default(query.Get("limit"), 5)),
		Ranking:    query.Get("ranking"),
	}
}

func parseInt64Query(value string) int64 {
	return parseInt64Default(value, 0)
}

func parseInt64Default(value string, fallback int64) int64 {
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func valueOrDefault(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func isJSONRequest(r *http.Request, body []byte) bool {
	contentType := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.Contains(contentType, "protobuf") || strings.Contains(contentType, "octet-stream") {
		return false
	}
	if strings.Contains(contentType, "json") {
		return true
	}
	for _, b := range body {
		switch b {
		case ' ', '\n', '\r', '\t':
			continue
		case '{', '[':
			return true
		default:
			return false
		}
	}
	return false
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(payload)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSONResponse(w, status, map[string]string{"error": fmt.Sprint(err)})
}
