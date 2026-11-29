# PeriscopIQ Go SDK

Server-side event capture for [PeriscopIQ](https://docs.periscopiq.com), a privacy-first app
analytics service. This SDK sends in Zero-ID mode (the default): no user or device identifiers.
It has no dependencies beyond the Go standard library. The optional Anonymous Cohort mode is
not implemented in this Go SDK.

This server SDK stores nothing on an end-user device and sends no end-user identifier by default.

Documentation: https://docs.periscopiq.com

## Install

Not yet tagged or published. Until a release tag exists, depend on a commit:

```sh
go get github.com/periscopiq/periscopiq-go@main
```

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

Run `go test ./...` from the repository root. The tests read the shared scenario JSON and wire
fixtures vendored under `conformance/` and use an in-memory HTTP transport.

## License

MIT. See [LICENSE](LICENSE).
