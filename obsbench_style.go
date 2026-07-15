package fathom

import (
	"fmt"
	"math/rand/v2"
)

type ObsbenchStyleConfig struct {
	Traces        int
	SpansPerTrace int
	Seed          uint64
	ErrorPercent  int
}

func ObsbenchStyleEvents(cfg ObsbenchStyleConfig) []EventAtom {
	if cfg.Traces <= 0 {
		cfg.Traces = 100
	}
	if cfg.SpansPerTrace <= 0 {
		cfg.SpansPerTrace = 10
	}
	if cfg.ErrorPercent <= 0 {
		cfg.ErrorPercent = 5
	}
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x517cc1b727220a95))
	services := []string{"api-gateway", "checkout", "payments", "inventory", "shipping", "billing"}
	events := make([]EventAtom, 0, cfg.Traces*(cfg.SpansPerTrace+2))
	for traceIX := range cfg.Traces {
		service := services[int((uint64(traceIX)+cfg.Seed)%uint64(len(services)))]
		traceID := StableID("obsbench-trace", cfg.Seed, traceIX)
		rootLatency := float64(110+rng.IntN(240)) + rng.Float64()
		isError := traceIX%max(1, 100/cfg.ErrorPercent) == 0
		if isError {
			rootLatency *= 2.5
		}
		traceStart := baseTS + int64(traceIX)*25_000_000
		parentSpanID := ""
		for spanIX := range cfg.SpansPerTrace {
			spanID := StableID("obsbench-span", traceID, spanIX)
			latency := float64(5+rng.IntN(40)) + rng.Float64()
			operation := fmt.Sprintf("child-op-%02d", spanIX%12)
			status := "ok"
			if spanIX == 0 {
				latency = rootLatency
				operation = fmt.Sprintf("root-op-%02d", traceIX%8)
				if isError {
					status = "error"
				}
			}
			start := traceStart + int64(spanIX)*1_000_000
			end := start + int64(latency*1_000_000)
			events = append(events, EventAtom{
				EventID:       StableID("obsbench-style-span", traceID, spanIX),
				TsStartNS:     start,
				TsEndNS:       &end,
				SignalKind:    SignalSpan,
				ServiceName:   service,
				TraceID:       traceID,
				SpanID:        spanID,
				ParentSpanID:  parentSpanID,
				OperationName: operation,
				StatusCode:    status,
				Attrs: map[string]any{
					"latency_ms": latency,
					"span.role":  spanRole(spanIX),
				},
			})
			if spanIX == 0 {
				parentSpanID = spanID
			}
		}
		if isError {
			severity := 17
			events = append(events, EventAtom{
				EventID:     StableID("obsbench-style-log", traceID, "root-error"),
				TsStartNS:   traceStart + 500_000,
				SignalKind:  SignalLog,
				ServiceName: service,
				TraceID:     traceID,
				SpanID:      StableID("obsbench-span", traceID, 0),
				Severity:    &severity,
				Body:        fmt.Sprintf("root operation timeout trace_seq=%d request_id=%s", traceIX, StableID("request", traceID)),
				Attrs: map[string]any{
					"exception.type": "TimeoutError",
				},
			})
		}
		metricValue := rootLatency
		events = append(events, EventAtom{
			EventID:      StableID("obsbench-style-metric", traceID, "root-latency"),
			TsStartNS:    traceStart + int64(cfg.SpansPerTrace+1)*1_000_000,
			SignalKind:   SignalMetric,
			ServiceName:  service,
			MetricName:   "trace.root.duration",
			NumericValue: &metricValue,
			Attrs: map[string]any{
				"operation": fmt.Sprintf("root-op-%02d", traceIX%8),
			},
		})
	}
	return events
}

func spanRole(spanIX int) string {
	if spanIX == 0 {
		return "root"
	}
	return "child"
}
