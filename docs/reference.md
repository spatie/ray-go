---
title: Methods
weight: 5
---

See the [Go API reference](https://pkg.go.dev/github.com/spatie/ray-go) for signatures and the [usage guide](usage.md) for examples. Fluent entry methods return the same `*Entry`. Check `Err()` at the end.

| Purpose | API |
| --- | --- |
| New entry | `client.Entry(ctx)`, `client.Send(ctx, values...)`, `ray.Send(ctx, values...)` |
| Values | `Send`, `Raw`, `Debug`, `TypeName`, `ToJSON`, `JSON`, `Date` |
| Content | `Text`, `HTML`, `XML`, `File`, `Image`, `Link`, `Table`, `SendCustom`, `SendRequest` |
| Message updates | `Label`, `Color`, `Size`, `Expand`, `ExpandAll`, `Hide`, `Remove`, `UUID` |
| Colors | `Green`, `Orange`, `Yellow`, `Red`, `Purple`, `Blue`, `Gray`, `Grey` |
| Sizes | `Small`, `Large` |
| Screens | `NewScreen`, `ClearScreen`, `ClearAll`, `ScreenColor`, `ScreenGreen`, `ScreenOrange`, `ScreenRed`, `ScreenPurple`, `ScreenBlue`, `ScreenGray` |
| Execution | `Pause`, `Exception`, `Caller`, `Trace`, `Measure`, `MeasureFunc` |
| Conditional output | `When`, `ShowIf`, `RemoveWhen`, `Limit`, `Once` |
| Counters | `entry.Count`, `client.CounterValue`, `client.ClearCounters` |
| App control | `ShowApp`, `HideApp`, `Notify`, `Confetti`, `client.Windows`, `client.Theme` |
| Session settings | `client.Project`, `client.Enable`, `client.Disable`, `client.Enabled` |
| Rate limits | `client.Max`, `client.PerSecond`, `client.ClearRateLimits` |
| Timers | `entry.Measure`, `entry.MeasureFunc`, `client.StopTime` |
| Typed return value | `ray.Pass(ctx, client, value)` |

Go uses `When` for PHP's reserved word `if`, `Link` for `link` and `url`, and `Trace` for `trace` and `backtrace`. `TypeName` replaces `className`. `Date` and automatic `time.Time` rendering replace Carbon. Deprecated spelling aliases are omitted except `Grey`, which matches the color helpers.

Private member access, PHP INI inspection, dynamic macros, shutdown exception queues and process termination are not reproduced. See [PHP compatibility](https://github.com/spatie/ray-go/blob/main/PARITY.md) for the full scope and differences.
