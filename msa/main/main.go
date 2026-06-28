package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime/debug"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

var (
	httpRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total number of HTTP requests",
		},
		[]string{"path", "status"},
	)
	httpRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "http_request_duration_seconds",
			Help: "Duration of HTTP requests in seconds",
			Buckets: prometheus.DefBuckets,
		}, 
		[]string{"path"},
	)	
)

func initLogger() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func metricsMiddleware(path string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := otel.Tracer("msa-servoce").Start(ctx, "handle_request")
		defer span.End()

		traceID := span.SpanContext().TraceID().String()
		r = r.WithContext(context.WithValue(ctx, "trace_id", traceID))

		rw := &responseWriter{w, http.StatusOK}
		next.ServeHTTP(rw, r)

		duration := time.Since(start).Seconds()
		httpRequestsTotal.WithLabelValues(path, fmt.Sprintf("%d", rw.statusCode)).Inc()
		httpRequestDuration.WithLabelValues(path).Observe(duration)
	}
}

func homeHanlder(w http.ResponseWriter, r *http.Request) {
	traceID, _ := r.Context().Value("trace_id").(string)
	slog.Info("Received request", "path", r.URL.Path, "status", 200, "trace_id", traceID)
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Hello, Observability Homelab!\n")
}

func errorHandler(w http.ResponseWriter, r *http.Request) {
	traceID, _ := r.Context().Value("trace_id").(string)
	stack := string(debug.Stack())
	slog.Info("Received request", "path", r.URL.Path, "status", http.StatusInternalServerError, "detail", "simulated error", "stack", stack, "trace_id", traceID)
	w.WriteHeader(http.StatusInternalServerError)
	fmt.Fprintf(w, "Oops! Something went wrong.\n")
}

func main() {

	initLogger()

	ctx := context.Background()

	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint("tempo.monitoring:4318"),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		slog.Error("Cannot create OTLP Exporter", "error", err.Error())
		os.Exit(1)
	}

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceNameKey.String("msa-service"),
	)

	tp := trace.NewTracerProvider(
		trace.WithBatcher(exporter),
		trace.WithResource(res),
	)

	defer func() { _ = tp.Shutdown(ctx) }()

	otel.SetTracerProvider(tp)

	http.HandleFunc("/", metricsMiddleware("/", homeHanlder))
	http.HandleFunc("/error", metricsMiddleware("/error", errorHandler))
	http.Handle("/metrics", promhttp.Handler())

	port := "8080"
	slog.Info("Starting server", "port", port)

	err = http.ListenAndServe(":"+port, nil)
	if err != nil {
		slog.Error("Server failed to start", "error", err.Error())
		os.Exit(1)
	}
}
