package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"yaop/fathom"
)

func main() {
	events := flag.Int("events", 200, "number of synthetic telemetry events to generate")
	input := flag.String("input", "", "OTLP JSON fixture path; when set, synthetic generation is skipped")
	obsbenchLogs := flag.String("obsbench-logs", "", "Amber obsbench zstd NDJSON log dataset path; when set, synthetic generation is skipped")
	obsbenchLimit := flag.Int("obsbench-limit", 0, "maximum obsbench log records to import; 0 means all")
	obsbenchStyleTraces := flag.Int("obsbench-style-traces", 0, "generate obsbench-style multi-signal trace workload; when >0, synthetic generation is skipped")
	obsbenchStyleSpans := flag.Int("obsbench-style-spans", 10, "spans per trace for -obsbench-style-traces")
	emitOTLP := flag.String("emit-otlp", "", "write generated synthetic events as OTLP JSON fixture and exit")
	ablate := flag.Bool("ablate", false, "write ablation_report.json for motif/residual policy search")
	minMotifSupport := flag.Int("min-motif-support", 3, "minimum support required to promote a trace signature to motif")
	rawThreshold := flag.Float64("raw-threshold", 3, "surprise score threshold for raw episode retention")
	residualThreshold := flag.Float64("residual-threshold", 1.5, "surprise score threshold for residual retention")
	seed := flag.Uint64("seed", 7, "deterministic synthetic generator seed")
	out := flag.String("out", "", "directory for CROS-0 segment artifacts")
	store := flag.String("store", "", "CROS engine root; when set, ingest the segment into the store")
	segmentID := flag.String("segment-id", "", "segment id for store ingest")
	storeQuery := flag.Bool("store-query", false, "after store ingest, load the store and print merged query results")
	queryOnly := flag.Bool("query-only", false, "with -store, query an existing store without ingesting new events")
	storeBench := flag.Bool("store-bench", false, "with -store, run built-in query benchmark report")
	explain := flag.Bool("explain", false, "with -store, build an incident context bundle")
	explainRecall := flag.Bool("explain-recall", false, "with -store, compare indexed explain with full compact reconstruction")
	readiness := flag.Bool("readiness", false, "with -store, run the current project-readiness gate")
	logGate := flag.Bool("log-corpus-gate", false, "with -store, run the external log corpus gate")
	serve := flag.Bool("serve", false, "with -store, run the HTTP query-layer service")
	addr := flag.String("addr", "127.0.0.1:8099", "listen address for -serve")
	traceID := flag.String("trace-id", "", "store query trace id filter")
	service := flag.String("service", "", "store query service filter")
	metric := flag.String("metric", "", "metric name filter for -explain (empty matches all metrics)")
	ranking := flag.String("ranking", "", "candidate ranking for -explain: exclusive (default), inclusive, or degradation (requires -start-ns)")
	limit := flag.Int("limit", 5, "result limit for -explain")
	errorsOnly := flag.Bool("errors-only", false, "store query only segments with errors")
	startNS := flag.Int64("start-ns", 0, "store query inclusive start timestamp in unix nanos")
	endNS := flag.Int64("end-ns", 0, "store query inclusive end timestamp in unix nanos")
	printSummary := flag.Bool("summary", true, "print segment summary as JSON")
	flag.Parse()

	if *out == "" && *store == "" && *emitOTLP == "" {
		fmt.Fprintln(os.Stderr, "-out or -store is required")
		os.Exit(2)
	}
	if *serve {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-serve requires -store")
			os.Exit(2)
		}
		if err := fathom.ServeHTTP(*store, *addr); err != nil {
			fmt.Fprintf(os.Stderr, "serve: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if *queryOnly {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-query-only requires -store")
			os.Exit(2)
		}
		printStoreQuery(*store, fathom.CatalogEntry{}, queryFilter(*traceID, *service, *errorsOnly, *startNS, *endNS))
		return
	}
	if *storeBench {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-store-bench requires -store")
			os.Exit(2)
		}
		printStoreBenchmark(*store)
		return
	}
	if *explain {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-explain requires -store")
			os.Exit(2)
		}
		printExplain(*store, fathom.ExplainFilter{Service: *service, MetricName: *metric, StartNS: *startNS, EndNS: *endNS, Limit: *limit, Ranking: *ranking})
		return
	}
	if *explainRecall {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-explain-recall requires -store")
			os.Exit(2)
		}
		printExplainRecall(*store, fathom.ExplainFilter{Service: *service, MetricName: *metric, StartNS: *startNS, EndNS: *endNS, Limit: *limit, Ranking: *ranking})
		return
	}
	if *readiness {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-readiness requires -store")
			os.Exit(2)
		}
		printReadiness(*store, fathom.ExplainFilter{Service: *service, MetricName: *metric, StartNS: *startNS, EndNS: *endNS, Limit: *limit, Ranking: *ranking})
		return
	}
	if *logGate {
		if *store == "" {
			fmt.Fprintln(os.Stderr, "-log-corpus-gate requires -store")
			os.Exit(2)
		}
		printLogCorpusGate(*store)
		return
	}

	eventAtoms := fathom.SyntheticEvents(*events, *seed)
	if *input != "" {
		loaded, err := fathom.LoadOTLPJSON(*input)
		if err != nil {
			fmt.Fprintf(os.Stderr, "load input: %v\n", err)
			os.Exit(1)
		}
		eventAtoms = loaded
	}
	if *obsbenchLogs != "" {
		loaded, err := fathom.LoadObsbenchLogDataset(*obsbenchLogs, *obsbenchLimit)
		if err != nil {
			fmt.Fprintf(os.Stderr, "load obsbench logs: %v\n", err)
			os.Exit(1)
		}
		eventAtoms = loaded
	}
	if *obsbenchStyleTraces > 0 {
		eventAtoms = fathom.ObsbenchStyleEvents(fathom.ObsbenchStyleConfig{
			Traces:        *obsbenchStyleTraces,
			SpansPerTrace: *obsbenchStyleSpans,
			Seed:          *seed,
			ErrorPercent:  5,
		})
	}
	if *emitOTLP != "" {
		if err := fathom.WriteOTLPJSONFixture(eventAtoms, *emitOTLP); err != nil {
			fmt.Fprintf(os.Stderr, "emit otlp: %v\n", err)
			os.Exit(1)
		}
		return
	}

	options := fathom.EncodeOptions{
		MinMotifSupport:   *minMotifSupport,
		RawThreshold:      *rawThreshold,
		ResidualThreshold: *residualThreshold,
	}
	id := *segmentID
	if id == "" {
		id = "cros0-segment"
	}
	segment := fathom.EncodeSegmentWithOptions(eventAtoms, id, options)
	if *out != "" {
		if err := fathom.WriteSegment(segment, *out); err != nil {
			fmt.Fprintf(os.Stderr, "write segment: %v\n", err)
			os.Exit(1)
		}
	}
	if *ablate {
		if *out == "" {
			fmt.Fprintln(os.Stderr, "-ablate requires -out")
			os.Exit(2)
		}
		report, err := fathom.RunAblation(eventAtoms)
		if err != nil {
			fmt.Fprintf(os.Stderr, "ablation: %v\n", err)
			os.Exit(1)
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "ablation json: %v\n", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*out+"/ablation_report.json", append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write ablation: %v\n", err)
			os.Exit(1)
		}
	}
	if *store != "" {
		engine, err := fathom.OpenEngine(*store)
		if err != nil {
			fmt.Fprintf(os.Stderr, "open store: %v\n", err)
			os.Exit(1)
		}
		entry, err := engine.IngestEvents(id, eventAtoms, options)
		if err != nil {
			fmt.Fprintf(os.Stderr, "store ingest: %v\n", err)
			os.Exit(1)
		}
		if *storeQuery {
			printStoreQuery(*store, entry, queryFilter(*traceID, *service, *errorsOnly, *startNS, *endNS))
			return
		}
	}
	if *printSummary {
		data, err := json.MarshalIndent(fathom.SegmentSummary(segment), "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "summary: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(string(data))
	}
}

func printStoreBenchmark(root string) {
	engine, err := fathom.OpenEngine(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	report, err := engine.BenchmarkQueries()
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark queries: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark json: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
}

func printExplain(root string, filter fathom.ExplainFilter) {
	engine, err := fathom.OpenEngine(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	bundle, err := engine.Explain(filter)
	if err != nil {
		fmt.Fprintf(os.Stderr, "explain: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "explain json: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
}

func printExplainRecall(root string, filter fathom.ExplainFilter) {
	engine, err := fathom.OpenEngine(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	report, err := engine.ExplainRecall(filter)
	if err != nil {
		fmt.Fprintf(os.Stderr, "explain recall: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "explain recall json: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
}

func printReadiness(root string, filter fathom.ExplainFilter) {
	engine, err := fathom.OpenEngine(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	report, err := engine.Readiness(filter)
	if err != nil {
		fmt.Fprintf(os.Stderr, "readiness: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "readiness json: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
}

func printLogCorpusGate(root string) {
	engine, err := fathom.OpenEngine(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	report, err := engine.ExternalLogGate()
	if err != nil {
		fmt.Fprintf(os.Stderr, "log corpus gate: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "log corpus gate json: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
}

func queryFilter(traceID, service string, errorsOnly bool, startNS, endNS int64) fathom.QueryFilter {
	filter := fathom.QueryFilter{Kind: fathom.QueryAll, TraceID: traceID, Service: service, ErrorsOnly: errorsOnly, StartNS: startNS, EndNS: endNS}
	switch {
	case traceID != "":
		filter.Kind = fathom.QueryTraceID
	case service != "":
		filter.Kind = fathom.QueryServiceP99
	case errorsOnly:
		filter.Kind = fathom.QueryTopErrors
	}
	return filter
}

func printStoreQuery(root string, ingested fathom.CatalogEntry, filter fathom.QueryFilter) {
	engine, err := fathom.OpenEngine(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	payload := struct {
		Ingested fathom.CatalogEntry        `json:"ingested,omitempty"`
		Stats    fathom.EngineStats         `json:"stats"`
		Query    fathom.PlannedQueryResults `json:"query"`
	}{Ingested: ingested}
	payload.Stats, err = engine.Stats()
	if err != nil {
		fmt.Fprintf(os.Stderr, "store stats: %v\n", err)
		os.Exit(1)
	}
	payload.Query, err = engine.QueriesWithPlan(filter)
	if err != nil {
		fmt.Fprintf(os.Stderr, "store queries: %v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "store query json: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
}
