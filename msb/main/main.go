package main

import (
	"context"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.41.0"
)

func initLogger() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
}

func main() {
	initLogger()

	ctx := context.Background()
	exporter, err := otlptracehttp.New(ctx, 
		otlptracehttp.WithEndpoint("tempo.monitoring:4318"),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		slog.Error("Cannot establish OTLP Exporter", "error", err.Error())
		os.Exit(1)
	}


	res := resource.NewWithAttributes(
		semconv.SchemaURL, 
		semconv.ServiceNameKey.String("msb-service"),
	)	

	tp := trace.NewTracerProvider(
		trace.WithBatcher(exporter), 
		trace.WithResource(res),
	)

	defer func() { _ = tp.Shutdown(ctx) }()
	
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	targetBaseURL := os.Getenv("TARGET_URL")
	if targetBaseURL == "" {
		targetBaseURL = "http://localhost:8080"
	}
	endpoints := []string{"/", "/error"}

	threadsS := os.Getenv("THREADS")
	threads, err := strconv.Atoi(threadsS)
	if err != nil {
		threads = 50
	}

	slog.Info("Starting traffic generator", "target", targetBaseURL, "threads", strconv.Itoa(threads))

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	client := &http.Client{Timeout: 5 * time.Second}

	for range ticker.C {
		for i := 0; i < threads; i++ {
			go func () {
				endpoint := endpoints[rand.IntN(len(endpoints))]
				targetURL := targetBaseURL + endpoint

				slog.Info("Sending request", "url", targetURL)

				ctx, span := otel.Tracer("msb-service").Start(context.Background(), "send_request")
				defer span.End()

				req, err := http.NewRequestWithContext(ctx, "GET", targetURL, nil)
				if err != nil {
					slog.Error("Request failed", "url", targetURL, "error", err.Error())
					return
				}

				otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

				resp, err := client.Do(req)
				if err != nil {
					slog.Error("Request failed", "url", targetURL, "error", err.Error())
					return
				}
				defer resp.Body.Close()

				traceID := span.SpanContext().TraceID().String()
				buf, err := io.ReadAll(resp.Body)
				if err != nil {
					slog.Error("Failed to read body", "url", targetURL, "trace_id", traceID, "error", err.Error())
					resp.Body.Close()
					return
				}
				msg := string(buf)
				
				slog.Info("Request completed", "url", targetURL, "traceID", traceID, "status_code", resp.StatusCode, "message", msg)
			}()
		}
	}
}
