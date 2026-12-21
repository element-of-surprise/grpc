package oteltrace

import (
	"context"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gostdlib/base/telemetry/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// errorCounter is a slog.Handler that counts records at slog.LevelError or above.
type errorCounter struct {
	n *atomic.Int64
}

type receiver struct {
	collector.UnimplementedTraceServiceServer
	received chan string
}

func (r receiver) Export(_ context.Context, req *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	for _, res := range req.ResourceSpans {
		for _, scope := range res.ScopeSpans {
			for _, span := range scope.Spans {
				r.received <- span.Name
			}
		}
	}
	return &collector.ExportTraceServiceResponse{}, nil
}

func TestExportAfterCollectorStarts(t *testing.T) {
	t.Setenv("TracingTLS", "false")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	// Reserve the endpoint but don't serve until after the exporter's readiness check has expired.
	exp, err := newExporter(ctx, l.Addr().String(), 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	s := grpc.NewServer()
	collector.RegisterTraceServiceServer(s, receiver{received: got})
	go s.Serve(l)
	defer s.Stop()
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp))
	defer tp.Shutdown(ctx)
	conn := exp.(*exporter).conn
	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		if !conn.WaitForStateChange(ctx, state) {
			t.Fatalf("collector connection did not recover: %s", state)
		}
	}
	_, span := tp.Tracer("test").Start(ctx, "reconnected")
	span.End()
	if err := tp.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case name := <-got:
		if name != "reconnected" {
			t.Fatalf("collector received span %q", name)
		}
	case <-ctx.Done():
		t.Fatal("collector received no span")
	}
}

func (h errorCounter) Enabled(context.Context, slog.Level) bool { return true }

func (h errorCounter) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.n.Add(1)
	}
	return nil
}

func (h errorCounter) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h errorCounter) WithGroup(string) slog.Handler      { return h }

func TestExporter(t *testing.T) {
	// Sequential: mutates the default logger.
	ctx := t.Context()
	t.Setenv("TracingTLS", "false")

	// An address nothing listens on: reserve a port, then release it.
	dead, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("TestExporter: net.Listen: %s", err)
	}
	deadAddr := dead.Addr().String()
	dead.Close()

	lis, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("TestExporter: net.Listen: %s", err)
	}

	grpcServer := grpc.NewServer()
	go grpcServer.Serve(lis)
	defer grpcServer.Stop()

	origLog := log.Default()
	t.Cleanup(
		func() {
			log.Set(origLog)
		},
	)

	tests := []struct {
		name         string
		endpoint     string
		wantErr      bool
		wantErrorLog bool
	}{
		{
			name:    "Error: empty endpoint",
			wantErr: true,
		},
		{
			name:         "Success: unreachable endpoint still returns a provider and logs an error",
			endpoint:     deadAddr,
			wantErrorLog: true,
		},
		{
			name:     "Success: reachable endpoint",
			endpoint: lis.Addr().String(),
		},
	}

	for _, test := range tests {
		errLogs := &atomic.Int64{}
		log.Set(slog.New(errorCounter{n: errLogs}))

		tp, err := newExporter(ctx, test.endpoint, 250*time.Millisecond)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestExporter(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestExporter(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			continue
		}
		if tp == nil {
			t.Errorf("TestExporter(%s): got nil provider, want non-nil", test.name)
			continue
		}
		if err := tp.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if state := tp.(*exporter).conn.GetState(); state != connectivity.Shutdown {
			t.Errorf("connection not closed on Shutdown: %s", state)
		}

		if gotErrorLog := errLogs.Load() > 0; gotErrorLog != test.wantErrorLog {
			t.Errorf("TestExporter(%s): got error logged == %v, want %v", test.name, gotErrorLog, test.wantErrorLog)
		}
	}
}
