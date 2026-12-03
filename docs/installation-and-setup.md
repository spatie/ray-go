---
title: Installation and setup
weight: 2
---

This package can be installed in any Go application.

Requires Go 1.27 or newer. Install Go from [go.dev](https://go.dev/dl/) and download the [Ray desktop app](https://myray.app).

Add the package to your application:

```sh
go get github.com/spatie/ray-go@v0.1.0
```

Open Ray, then send your first message:

```go
func debug(ctx context.Context) error {
	return ray.Send(ctx, "Hello world").Green().Err()
}
```

Import `context` and `ray "github.com/spatie/ray-go"`. Ray listens on `localhost:23517` by default. See [configuration](configuration.md) for remote hosts and path mapping.
