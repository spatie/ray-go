---
title: Configuration
weight: 3
---

By default, Ray is listening on `localhost:23517`. You can configure another host and port using `Config`. Start with `DefaultConfig`, change settings, then create an explicit client.

```go
func debug(ctx context.Context) error {
	cfg := ray.DefaultConfig()
	cfg.Host = "localhost"
	cfg.Port = 23517
	cfg.ProjectName = "My project"
	cfg.ReportErrors = true
	client, err := ray.New(cfg)
	if err != nil {
		return err
	}
	return client.Send(ctx, "configured").Err()
}
```

The default settings are:

| Field | Default |
| --- | --- |
| `Host` | `localhost` |
| `Port` | `23517` |
| `Timeout` | two seconds |
| `Enabled` | `true` |
| `ReportErrors` | `false` |
| `ProjectName` | empty string |
| `RemotePath`, `LocalPath` | no mapping |
| `AlwaysSendRawValues` | `false` |

Pass your settings to `New` when creating the client.

## Environment settings

Load environment variables explicitly with `ConfigFromEnv`, then apply your code settings afterward:

```go
func debugFromEnv(ctx context.Context) error {
	cfg, err := ray.ConfigFromEnv()
	if err != nil {
		return err
	}
	cfg.ProjectName = "Code overrides the environment"
	client, err := ray.New(cfg)
	if err != nil {
		return err
	}
	return client.Send(ctx, "configured").Err()
}
```

Supported variables are `RAY_HOST`, `RAY_PORT`, `RAY_ENABLED`, `RAY_PROJECT_NAME`, `RAY_REMOTE_PATH`, `RAY_LOCAL_PATH` and `RAY_ALWAYS_SEND_RAW_VALUES`.

## Remote debugging

Map remote source paths to local editor paths:

```go
func debugRemote(ctx context.Context) error {
	cfg := ray.DefaultConfig()
	cfg.RemotePath = "/var/www/my-project"
	cfg.LocalPath = "/Users/freek/my-project"
	client, err := ray.New(cfg)
	if err != nil {
		return err
	}
	return client.Send(ctx, "remote").Err()
}
```

Keep the Ray port private and use an SSH tunnel for remote debugging. Ray messages use unencrypted HTTP.

## Reporting errors

When Ray is closed or unavailable, sending does not fail your application by default. Set `ReportErrors = true` to report transport failures through `Entry.Err()`. Preparation, serialization, hook and context cancellation errors are always retained. `Windows` and `Theme` always report query failures. Check `Err` at the end of fluent chains.

The first error stops later sends on that entry.

## Customizing behavior

You can customize how a client sends messages:

- `Transport` replaces message delivery and app queries.
- `OriginFactory` supplies clickable source links.
- `PayloadFinder` converts your own types to Ray payloads.
- `BeforeSend` can change the request's payloads and metadata, or return an error to stop delivery.
- `AfterSend` receives the request after delivery, including ignored connection failures.

Callbacks may run concurrently when you share a client across goroutines.

```go
func debugCustom(ctx context.Context) error {
	cfg := ray.DefaultConfig()
	cfg.PayloadFinder = func(value any) (ray.Payload, bool, error) {
		if text, ok := value.(string); ok {
			return ray.Payload{Type: "custom", Content: map[string]any{
				"content": strings.ToUpper(text), "label": "Uppercase",
			}}, true, nil
		}
		return ray.Payload{}, false, nil
	}
	cfg.BeforeSend = func(request *ray.Request) error {
		request.Meta["tenant"] = "Spatie"
		return nil
	}
	client, err := ray.New(cfg)
	if err != nil {
		return err
	}
	return client.Send(ctx, "customized").Err()
}
```

This example also imports `strings`. Custom payloads follow the [Ray protocol](https://myray.app/docs/developing-ray-libraries/payload).
