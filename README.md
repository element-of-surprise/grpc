# grpc

gRPC servers, request metadata, tracing and retry adapters for services using `github.com/gostdlib/base`.

| Previous path under `github.com/gostdlib/base` | New path under `github.com/element-of-surprise/grpc` |
|---|---|
| `rpc/grpc/server` | `server` |
| `context/grpc` | `context` |
| `telemetry/otel/trace/sampler/filters/grpc` | `sampler` |
| `retry/exponential/helpers/grpc` | `retry` |
| `errors/example` (including `proto`) | `errors/example` |

Change producers and readers of request metadata together: the context key belongs to the new package. The example
protobuf service keeps its wire name, message types and HTTP route. Do not link the old and new copies of its generated
Go package into the same process, since both register the same protobuf descriptors.

## Collector tracing

With the transport-independent version of `base`, services using `TracingEndpoint` opt into OTLP over gRPC:

```go
import (
    "github.com/element-of-surprise/grpc/oteltrace"
    goinit "github.com/gostdlib/base/init"
)

// In main:
goinit.Service(args, goinit.WithTraceExporterFactory(oteltrace.New))
defer goinit.Close(args)
```

Set `TracingTLS=true` for a TLS collector with system trust roots. An unreachable collector is logged at startup;
the exporter keeps reconnecting. `base` still owns sampling, batching, global registration and shutdown.

## Retry

Use `retry.New()` from this module and pass its `ErrTransformer` method to `base/retry/exponential.WithErrTransformer`.
The adapter is derived from Azure/retry commit `3a6893b45f6d` (see `retry/LICENSE`); it uses the public base retry errors.

## Regenerating the example

Run `go generate ./errors/example` for the enum stringers. For the protobuf, gateway and Swagger outputs, use
`protoc` 33.4 with the following local plugins on `PATH`:

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install github.com/planetscale/vtprotobuf/cmd/protoc-gen-go-vtproto@v0.4.0
go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway@v2.24.0
go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2@v2.16.2
go mod download github.com/grpc-ecosystem/grpc-gateway@v1.16.0
protoc -I. -I"$(go env GOMODCACHE)/github.com/grpc-ecosystem/grpc-gateway@v1.16.0/third_party/googleapis" \
  --go_out=paths=source_relative:. --go-vtproto_out=paths=source_relative:. \
  --grpc-gateway_out=paths=source_relative,generate_unbound_methods=true:. \
  --openapiv2_out=. errors/example/proto/example.proto
```

The v1 module above supplies only the Google API `.proto` includes. The gateway runtime is v2.
The optional `bufme` tool is pinned in `tools/bufme` so its legacy build dependencies are not part of the service module.
