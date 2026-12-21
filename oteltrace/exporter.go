// Package oteltrace exports OpenTelemetry spans to an OTLP collector over gRPC.
package oteltrace

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/gostdlib/base/telemetry/log"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// New constructs a span exporter for endpoint. Set TracingTLS=true to use TLS with system root certificates.
// An unreachable collector is logged at startup; the exporter keeps reconnecting until shut down.
func New(ctx context.Context, endpoint string) (sdktrace.SpanExporter, error) {
	return newExporter(ctx, endpoint, 5*time.Second)
}

func newExporter(ctx context.Context, endpoint string, wait time.Duration) (sdktrace.SpanExporter, error) {
	if endpoint == "" {
		return nil, errors.New("empty OTLP collector endpoint")
	}
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if setting := os.Getenv("TracingTLS"); setting != "" {
		useTLS, err := strconv.ParseBool(setting)
		if err != nil {
			return nil, fmt.Errorf("invalid TracingTLS: %w", err)
		}
		if useTLS {
			creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
		}
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("create OTLP collector connection: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	conn.Connect()
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			break
		}
		if !conn.WaitForStateChange(waitCtx, state) {
			log.Default().Error("could not connect to the OTEL collector, traces will be dropped until it is reachable",
				"endpoint", endpoint, "waited", wait, "state", conn.GetState().String())
			break
		}
	}
	exp, err := otlptracegrpc.New(ctx, otlptracegrpc.WithGRPCConn(conn))
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	return &exporter{SpanExporter: exp, conn: conn}, nil
}

type exporter struct {
	sdktrace.SpanExporter
	conn *grpc.ClientConn
}

func (e *exporter) Shutdown(ctx context.Context) error {
	// WithGRPCConn leaves connection ownership with its caller, not the OTLP exporter.
	return errors.Join(e.SpanExporter.Shutdown(ctx), e.conn.Close())
}
