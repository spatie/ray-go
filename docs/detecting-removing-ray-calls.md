---
title: Detecting and removing Ray calls
weight: 6
---

Ray's PHPStan and Rector integrations analyze PHP source, so they cannot inspect Go applications. This package does not ship a Go source-rewriting command.

Use your editor's Go reference search to find calls to `ray.Send` and uses of `*ray.Client`. Plain text search can help, but it will miss renamed imports or wrapped calls. Remove debugging calls through the editor's Go-aware tooling and run your tests afterward.

Use `client.Disable()` or `Config.Enabled = false` to stop output without removing calls. The package does not automatically decide whether your application is running in production. Do not send credentials or personal data to Ray. Keep the debug port private.
