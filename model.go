package fathom

type SignalKind string
type EdgeType string
type RetentionClass string

const (
	SignalLog       SignalKind = "log"
	SignalMetric    SignalKind = "metric_point"
	SignalHistogram SignalKind = "metric_histogram"
	SignalSpan      SignalKind = "span"
	SignalExemplar  SignalKind = "exemplar"
	SignalEntity    SignalKind = "entity_event"

	EdgeParentChild   EdgeType = "parent_child"
	EdgeHappensBefore EdgeType = "happens_before"
	EdgeEntity        EdgeType = "entity"
	EdgeExemplar      EdgeType = "exemplar"
	EdgeConfig        EdgeType = "config"

	RetainSketchOnly RetentionClass = "sketch_only"
	RetainMotifDelta RetentionClass = "motif_delta"
	RetainResidual   RetentionClass = "residual"
	RetainRawEpisode RetentionClass = "raw_episode"
)

type EventAtom struct {
	EventID       string         `json:"event_id"`
	TsStartNS     int64          `json:"ts_start_ns"`
	TsEndNS       *int64         `json:"ts_end_ns,omitempty"`
	SignalKind    SignalKind     `json:"signal_kind"`
	ServiceName   string         `json:"service_name"`
	Attrs         map[string]any `json:"attrs,omitempty"`
	TraceID       string         `json:"trace_id,omitempty"`
	SpanID        string         `json:"span_id,omitempty"`
	ParentSpanID  string         `json:"parent_span_id,omitempty"`
	OperationName string         `json:"operation_name,omitempty"`
	StatusCode    string         `json:"status_code,omitempty"`
	Severity      *int           `json:"severity_number,omitempty"`
	MetricName    string         `json:"metric_name,omitempty"`
	NumericValue  *float64       `json:"numeric_value,omitempty"`
	Body          string         `json:"body,omitempty"`
}

type Signature struct {
	ServiceName   string     `json:"service_name"`
	OperationName string     `json:"operation_name,omitempty"`
	StatusCode    string     `json:"status_code,omitempty"`
	SignalKind    SignalKind `json:"signal_kind"`
}

func (e EventAtom) Signature() Signature {
	return Signature{
		ServiceName:   e.ServiceName,
		OperationName: e.OperationName,
		StatusCode:    e.StatusCode,
		SignalKind:    e.SignalKind,
	}
}

func (s Signature) Key() string {
	return string(s.SignalKind) + "\x1f" + s.ServiceName + "\x1f" + s.OperationName + "\x1f" + s.StatusCode
}

type CausalEdge struct {
	SrcEventID string   `json:"src_event_id"`
	DstEventID string   `json:"dst_event_id"`
	EdgeType   EdgeType `json:"edge_type"`
	Confidence float64  `json:"confidence"`
	Scope      string   `json:"scope"`
	LagNS      *int64   `json:"lag_ns,omitempty"`
}

type Motif struct {
	MotifID   string      `json:"motif_id"`
	Signature []Signature `json:"signature"`
	Support   int         `json:"support"`
}

type RetainedEvent struct {
	Event         EventAtom      `json:"event"`
	Retention     RetentionClass `json:"retention_class"`
	SurpriseScore float64        `json:"surprise_score"`
	MotifID       string         `json:"motif_id,omitempty"`
	Reason        string         `json:"reason"`
}

type QueryCertificate struct {
	QueryClass    string         `json:"query_class"`
	Algorithm     string         `json:"algorithm"`
	Guarantee     map[string]any `json:"guarantee"`
	CoveredFields []string       `json:"covered_fields"`
}

type Segment struct {
	SegmentID    string             `json:"segment_id"`
	Events       []RetainedEvent    `json:"events"`
	Edges        []CausalEdge       `json:"edges"`
	Motifs       []Motif            `json:"motifs"`
	Certificates []QueryCertificate `json:"certificates"`
}

type Manifest struct {
	FormatVersion string `json:"format_version"`
	SegmentID     string `json:"segment_id"`
	EventCount    int    `json:"event_count"`
	EdgeCount     int    `json:"edge_count"`
	MotifCount    int    `json:"motif_count"`
}

type Summary struct {
	EventCount       int                    `json:"event_count"`
	EdgeCount        int                    `json:"edge_count"`
	MotifCount       int                    `json:"motif_count"`
	RetentionClasses map[RetentionClass]int `json:"retention_classes"`
	Reasons          map[string]int         `json:"reasons"`
	TopMotifs        []Motif                `json:"top_motifs"`
}
