---
title: Testing
weight: 90
---

Run `go test -race ./...` to execute the tests and examples. Run `go vet ./...` for static checks and `go mod tidy -diff` to check dependency metadata. Format code with `gofmt -w .`.

The tests use real local HTTP capture servers and replacement transports. No Ray desktop app is required. CI runs on Linux, macOS and Windows.

`TestPHPProtocol` compares 58 requests with an actual PHP capture, preserving payload content and UUID relationships. It normalizes language-specific origins and version metadata, and compares embedded JSON semantically. XML formatting has separate Go-specific tests. See [fixture provenance](https://github.com/spatie/ray-go/blob/main/testdata/README.md) and [compatibility notes](https://github.com/spatie/ray-go/blob/main/PARITY.md).

Other tests exercise custom payload selection, transport replacement, origin mapping, hooks, cancellation, errors, limits, timers, concurrency and pause/continue/stop. Protocol tests do not establish desktop visual rendering. A manual desktop check is still useful before relying on custom renderers.
