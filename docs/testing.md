---
title: Testing
weight: 90
---

Run `go test -race ./...` to execute the tests and examples. Run `go vet ./...` for static checks and `go mod tidy -diff` to check dependency metadata. Format code with `gofmt -w .`.

Run `staticcheck ./...` for additional Go diagnostics. Install it with `go install honnef.co/go/tools/cmd/staticcheck@latest`.

The tests use real local HTTP capture servers and replacement transports. No Ray desktop app is required. CI runs on Linux, macOS and Windows.

CI runs on pushes and pull requests, and can also be started manually from the Actions tab. A release still requires completed green CI on the exact main commit, whether started by a push or manually.

See [fixture provenance](https://github.com/spatie/ray-go/blob/main/testdata/README.md) for the PHP protocol captures used by the tests.
