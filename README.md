# PeriscopIQ Go SDK

Zero-ID server-side event capture with no runtime dependencies beyond the Go standard library.
The module path is `github.com/periscopiq/periscopiq-go`; publication is an owner action that
mirrors this package into that dedicated repository and tags a release.

## Install

```sh
go get github.com/periscopiq/periscopiq-go@latest
```

Install after the owner has published a tag in the module repository.

## Quickstart

```go
package main

import periscopiq "github.com/periscopiq/periscopiq-go"

func run() error {
    analytics, err := periscopiq.NewClient(periscopiq.Options{
        AppID:      "app_YOUR_APP_ID",
        IngestKey:  "YOUR_SERVER_INGEST_KEY",
        AppVersion: "1.0.0",
    })
    if err != nil {
        return err
    }
    defer analytics.Shutdown()

    analytics.Event("job_completed", periscopiq.EventOptions{
        Params: map[string]any{"queue": "email"},
    })
    return nil
}
```

Keep the server ingest key in backend secret management. Record reviewed aggregate outcomes
using static names and bounded values only; never send IP addresses, request data, identifiers,
tokens, raw URLs, or free-text errors. `Shutdown()` drains pending events, and `OptOut()` discards
buffered events for the current process. The default `Flush()` and `Shutdown()` deadline is 10
seconds; use `FlushContext(ctx)` and `ShutdownContext(ctx)` to choose another deadline. Pending
events are dropped when it expires. Redirects are not followed, `Retry-After` is capped at 60
seconds, and params are copied when enqueued.

## Conformance

Run `go test ./...` from this directory. The test runner reads the shared scenario JSON and wire
fixtures from the monorepo and uses an in-memory HTTP transport.
