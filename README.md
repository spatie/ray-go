# Debug with Ray to fix problems faster

[![Latest version](https://img.shields.io/github/v/release/spatie/ray-go?style=flat-square)](https://github.com/spatie/ray-go/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/spatie/ray-go/ci.yml?branch=main&style=flat-square)](https://github.com/spatie/ray-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/spatie/ray-go.svg)](https://pkg.go.dev/github.com/spatie/ray-go)

This package can be installed in any Go application to send debug output to [Ray](https://myray.app), the desktop debugging app from [Spatie](https://spatie.be/).

Ray is a desktop debugging app that keeps the instant feedback you get from console output but lets you use the same debugging syntax across frameworks and languages.

- Send strings, maps, structs, HTML and images to Ray.
- Measure performance and pause execution in Go.
- Use themes to match your editor.

## Support us

[<img src="https://spatie.be/github-ad-image/ray-go.jpg" alt="Support Spatie's open source work" width="419px" />](https://spatie.be/github-ad-click/ray-go)

We invest a lot of resources into creating [best in class open source packages](https://spatie.be/open-source). You can support us by [buying one of our paid products](https://spatie.be/open-source/support-us).

We highly appreciate you sending us a postcard from your hometown, mentioning which of our package(s) you are using. You'll find our address on [our contact page](https://spatie.be/about-us). We publish all received postcards on [our virtual postcard wall](https://spatie.be/open-source/postcards).

## Installation

Requires Go 1.27 or newer and the [Ray desktop app](https://myray.app).

```sh
go get github.com/spatie/ray-go@v0.1.0
```

No PHP installation, framework or third-party Go dependency is needed.

## Usage

```go
func debug(ctx context.Context) error {
	return ray.Send(ctx, "Hello world", true).Green().Label("Go").Err()
}
```

Import `context` and `ray "github.com/spatie/ray-go"`.

Keep the returned entry to update a message. Check `Err()` at the end of a chain. Output is best-effort when the app is closed. Serialization, hook and context errors are still reported.

You can find the full documentation for using Ray with Go [on our documentation site](https://spatie.be/docs/ray-go/v1/introduction).

## Testing

```sh
go test -race ./...
go vet ./...
staticcheck ./...
```

Install Staticcheck with `go install honnef.co/go/tools/cmd/staticcheck@latest`. Protocol tests use local HTTP servers and do not require the Ray desktop app.

## Changelog

Please see [CHANGELOG](CHANGELOG.md) for more information on what has changed recently.

## Contributing

Please see [CONTRIBUTING](CONTRIBUTING.md) for details. Coding agents should read [AGENTS.md](AGENTS.md) and load the relevant skills in `.agents/skills/`.

## Security Vulnerabilities

Please review [our security policy](SECURITY.md) on how to report security vulnerabilities.

## Credits

- [Freek Van der Herten](https://github.com/freekmurze)
- [All Contributors](https://github.com/spatie/ray-go/graphs/contributors)

## License

The MIT License (MIT). Please see [License File](LICENSE.md) for more information.
