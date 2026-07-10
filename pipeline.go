package fathom

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
)

const baseTS int64 = 1_700_000_000_000_000_000

func StableID(parts ...any) string {
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		values = append(values, fmt.Sprint(part))
	}
	sum := sha256.Sum256([]byte(strings.Join(values, "\x1f")))
	return hex.EncodeToString(sum[:16])
}

func SyntheticEvents(count int, seed uint64) []EventAtom {
	if count <= 0 {
		return nil
	}

	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	services := []string{"checkout", "cart", "payment", "inventory"}
	operations := map[string]string{
		"checkout":  "POST /checkout",
		"cart":      "GET /cart",
		"payment":   "POST /charge",
		"inventory": "GET /stock",
	}

	traceCount := max(1, count/len(services))
	events := make([]EventAtom, 0, count)
	for traceIX := range traceCount {
		traceID := StableID("trace", seed, traceIX)
		parent := ""
		isFailure := traceIX%23 == 0
		isDrift := traceIX%41 == 0
		path := append([]string(nil), services...)
		if isDrift {
			path = append(path, "fraud")
			operations["fraud"] = "POST /risk-check"
		}

		for pos, service := range path {
			if len(events) >= count {
				return events
			}
			spanID := StableID(traceID, service, pos)
			status := "ok"
			if isFailure && service == "payment" {
				status = "error"
			}

			latency := math.Exp(4.2 + 0.35*rng.NormFloat64())
			if status == "error" {
				latency *= 4
			}
			tsStart := baseTS + int64(traceIX)*10_000_000 + int64(pos)*1_000_000
			tsEnd := tsStart + int64(latency*1_000_000)
			operation := operations[service]
			events = append(events, EventAtom{
				EventID:       StableID("span", traceID, service, pos),
				TsStartNS:     tsStart,
				TsEndNS:       &tsEnd,
				SignalKind:    SignalSpan,
				ServiceName:   service,
				TraceID:       traceID,
				SpanID:        spanID,
				ParentSpanID:  parent,
				OperationName: operation,
				StatusCode:    status,
				Attrs: map[string]any{
					"http.method": strings.Fields(operation)[0],
					"latency_ms":  math.Round(latency*1000) / 1000,
				},
			})
			parent = spanID

			if status == "error" && len(events) < count {
				severity := 17
				events = append(events, EventAtom{
					EventID:     StableID("log", traceID, service, pos),
					TsStartNS:   tsStart + 100,
					SignalKind:  SignalLog,
					ServiceName: service,
					TraceID:     traceID,
					SpanID:      spanID,
					Severity:    &severity,
					Body:        "payment provider timeout",
					Attrs: map[string]any{
						"exception.type": "TimeoutError",
					},
				})
			}
		}
	}
	return events
}

func BuildEdges(events []EventAtom) []CausalEdge {
	bySpan := map[string]EventAtom{}
	byService := map[string][]EventAtom{}
	for _, event := range events {
		byService[event.ServiceName] = append(byService[event.ServiceName], event)
		if event.SignalKind == SignalSpan && event.SpanID != "" {
			bySpan[event.SpanID] = event
		}
	}

	edges := make([]CausalEdge, 0, len(events))
	for _, event := range events {
		if event.ParentSpanID != "" {
			parent, ok := bySpan[event.ParentSpanID]
			if ok {
				lag := max(int64(0), event.TsStartNS-parent.TsStartNS)
				edges = append(edges, CausalEdge{
					SrcEventID: parent.EventID,
					DstEventID: event.EventID,
					EdgeType:   EdgeParentChild,
					Confidence: 1,
					Scope:      "intra_trace",
					LagNS:      &lag,
				})
			}
		}
		if event.SignalKind == SignalLog && event.SpanID != "" {
			span, ok := bySpan[event.SpanID]
			if ok {
				lag := max(int64(0), event.TsStartNS-span.TsStartNS)
				edges = append(edges, CausalEdge{
					SrcEventID: span.EventID,
					DstEventID: event.EventID,
					EdgeType:   EdgeHappensBefore,
					Confidence: 0.9,
					Scope:      "span_log",
					LagNS:      &lag,
				})
			}
		}
	}

	for _, serviceEvents := range byService {
		sort.Slice(serviceEvents, func(i, j int) bool {
			if serviceEvents[i].TsStartNS == serviceEvents[j].TsStartNS {
				return serviceEvents[i].EventID < serviceEvents[j].EventID
			}
			return serviceEvents[i].TsStartNS < serviceEvents[j].TsStartNS
		})
		for i := 1; i < len(serviceEvents); i++ {
			prev, cur := serviceEvents[i-1], serviceEvents[i]
			lag := cur.TsStartNS - prev.TsStartNS
			if lag <= 5_000_000 {
				edges = append(edges, CausalEdge{
					SrcEventID: prev.EventID,
					DstEventID: cur.EventID,
					EdgeType:   EdgeEntity,
					Confidence: 0.4,
					Scope:      "same_service_window",
					LagNS:      &lag,
				})
			}
		}
	}

	return edges
}

func LearnMotifs(events []EventAtom, minSupport int) []Motif {
	byTrace := map[string][]EventAtom{}
	for _, event := range events {
		if event.SignalKind == SignalSpan && event.TraceID != "" {
			byTrace[event.TraceID] = append(byTrace[event.TraceID], event)
		}
	}

	type motifCandidate struct {
		key       string
		signature []Signature
		support   int
	}
	candidates := map[string]motifCandidate{}
	for _, traceEvents := range byTrace {
		sort.Slice(traceEvents, func(i, j int) bool {
			return traceEvents[i].TsStartNS < traceEvents[j].TsStartNS
		})
		signature := make([]Signature, 0, len(traceEvents))
		keys := make([]string, 0, len(traceEvents))
		for _, event := range traceEvents {
			item := event.Signature()
			signature = append(signature, item)
			keys = append(keys, item.Key())
		}
		key := strings.Join(keys, "\x1e")
		candidate := candidates[key]
		if candidate.key == "" {
			candidate.key = key
			candidate.signature = signature
		}
		candidate.support++
		candidates[key] = candidate
	}

	ordered := make([]motifCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.support >= minSupport {
			ordered = append(ordered, candidate)
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].support == ordered[j].support {
			return ordered[i].key < ordered[j].key
		}
		return ordered[i].support > ordered[j].support
	})

	motifs := make([]Motif, 0, len(ordered))
	for i, candidate := range ordered {
		motifs = append(motifs, Motif{
			MotifID:   fmt.Sprintf("m%04d", i),
			Signature: candidate.signature,
			Support:   candidate.support,
		})
	}
	return motifs
}

func ScoreEvent(event EventAtom, motifLookup map[string]string, knownServices map[string]bool) (float64, string) {
	score := 0.0
	reasons := []string{}
	if event.StatusCode != "" && event.StatusCode != "ok" {
		score += 3
		reasons = append(reasons, "error_status")
	}
	if event.Severity != nil && *event.Severity >= 17 {
		score += 2
		reasons = append(reasons, "high_severity_log")
	}
	if len(knownServices) > 0 && !knownServices[event.ServiceName] {
		score += 1.5
		reasons = append(reasons, "unseen_service")
	}
	if event.SignalKind == SignalSpan {
		if _, ok := motifLookup[event.Signature().Key()]; !ok {
			score += 1
			reasons = append(reasons, "outside_known_motif")
		}
	}
	if latency, ok := eventLatencyMS(event); ok {
		score += min(2.0, math.Log1p(latency)/3.0)
	}
	if len(reasons) == 0 {
		return round4(score), "normal"
	}
	return round4(score), strings.Join(reasons, ",")
}

func EncodeSegment(events []EventAtom, segmentID string) Segment {
	return EncodeSegmentWithOptions(events, segmentID, DefaultEncodeOptions())
}

func EncodeSegmentWithOptions(events []EventAtom, segmentID string, options EncodeOptions) Segment {
	options = options.normalized()
	ordered := append([]EventAtom(nil), events...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].TsStartNS == ordered[j].TsStartNS {
			return ordered[i].EventID < ordered[j].EventID
		}
		return ordered[i].TsStartNS < ordered[j].TsStartNS
	})

	motifs := LearnMotifs(ordered, options.MinMotifSupport)
	motifLookup := map[string]string{}
	for _, motif := range motifs {
		for _, item := range motif.Signature {
			motifLookup[item.Key()] = motif.MotifID
		}
	}

	knownServices := make(map[string]bool, len(options.KnownServices))
	for _, service := range options.KnownServices {
		knownServices[service] = true
	}

	retained := make([]RetainedEvent, 0, len(ordered))
	for _, event := range ordered {
		score, reason := ScoreEvent(event, motifLookup, knownServices)
		motifID := motifLookup[event.Signature().Key()]
		retention := RetainSketchOnly
		switch {
		case score >= options.RawThreshold:
			retention = RetainRawEpisode
		case score >= options.ResidualThreshold:
			retention = RetainResidual
		case motifID != "":
			retention = RetainMotifDelta
		}
		retained = append(retained, RetainedEvent{
			Event:         event,
			Retention:     retention,
			SurpriseScore: score,
			MotifID:       motifID,
			Reason:        reason,
		})
	}

	return Segment{
		SegmentID: segmentID,
		Events:    retained,
		Edges:     BuildEdges(ordered),
		Motifs:    motifs,
		Certificates: []QueryCertificate{
			{
				QueryClass: "latency_p99_by_service",
				Algorithm:  "exact_in_cros0_placeholder_ddsketch_later",
				Guarantee: map[string]any{
					"prototype":             true,
					"relative_error_target": 0.01,
				},
				CoveredFields: []string{"service_name", "operation_name", "attrs.latency_ms"},
			},
			{
				QueryClass: "top_error_messages",
				Algorithm:  "exact_counter_in_cros0_placeholder_count_min_later",
				Guarantee: map[string]any{
					"prototype":      true,
					"epsilon_target": 0.001,
					"delta_target":   1e-6,
				},
				CoveredFields: []string{"body", "severity_number", "service_name"},
			},
		},
	}
}

func SegmentSummary(segment Segment) Summary {
	retention := map[RetentionClass]int{}
	reasons := map[string]int{}
	for _, event := range segment.Events {
		retention[event.Retention]++
		for _, reason := range strings.Split(event.Reason, ",") {
			if reason != "" {
				reasons[reason]++
			}
		}
	}
	topMotifs := append([]Motif{}, segment.Motifs...)
	if len(topMotifs) > 5 {
		topMotifs = topMotifs[:5]
	}
	return Summary{
		EventCount:       len(segment.Events),
		EdgeCount:        len(segment.Edges),
		MotifCount:       len(segment.Motifs),
		RetentionClasses: retention,
		Reasons:          reasons,
		TopMotifs:        topMotifs,
	}
}

// eventLatencyMS returns span latency in milliseconds. Recorded timestamps
// are the source of truth; the latency_ms attribute is a fallback for events
// without a usable end timestamp (index anchors, legacy fixtures).
func eventLatencyMS(event EventAtom) (float64, bool) {
	if event.TsEndNS != nil && *event.TsEndNS > event.TsStartNS {
		return float64(*event.TsEndNS-event.TsStartNS) / 1_000_000, true
	}
	return floatAttr(event.Attrs, "latency_ms")
}

func floatAttr(attrs map[string]any, key string) (float64, bool) {
	value, ok := attrs[key]
	if !ok {
		return 0, false
	}
	switch typed := value.(type) {
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	default:
		return 0, false
	}
}

func round4(v float64) float64 {
	return math.Round(v*10_000) / 10_000
}
