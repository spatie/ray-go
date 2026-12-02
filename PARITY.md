# PHP compatibility

The source of truth is [spatie/ray at dd0a280](https://github.com/spatie/ray/tree/dd0a28063c15e847f5d67a5855c97c273ddfe693) and its [vanilla PHP guide](https://myray.app/docs/php/vanilla-php/usage). The [Rust port](https://github.com/spatie/ray-rust/tree/8ae8e2609e1273da7d426b3facc9eba314845b3b) supplied protocol lessons and captured PHP fixtures. This package does not wrap either runtime.

## Implemented

- Ray's HTTP envelope, message UUIDs, multi-value sends, bool/null handling, large positive integers and message updates.
- Colors, sizes, labels, expansion controls, collapse/removal, screens and screen colors.
- Notifications, separators, confetti, show/hide app, windows and theme queries.
- Text, HTML, custom payloads, links, tables, JSON, XML, images and UTF-8 file contents.
- Date display through `time.Time`, including null dates.
- Per-client enablement, project names, named and callsite counters, monotonic timers, callback timing, per-callsite limits, once, total limits and sliding per-second limits.
- Conditional gates, conditional callbacks, removal and typed pass-through values.
- Caller and stack display, error display and pause/continue/stop with context cancellation.
- Replacement transport, payload finder, origin factory, before-send and after-send hooks. These are per-client rather than global. Public payloads and metadata remain extensible.

`TestPHPProtocol` sends the portable scenario through an HTTP server and compares 58 requests with an actual PHP capture. It checks UUID relationships, scalar payload content and project metadata. Origin presence is checked separately because source locations and runtime metadata differ. Embedded JSON is compared semantically. Two PHP DOM XML formatting cases are excluded and tested separately against Go output. See [fixture provenance](testdata/README.md).

The HTTP tests also exercise custom conversions for values JSON cannot serialize, replacement transport queries, mapped origins, hooks, current stack frames, error propagation, gates, counters, timers, limits, cancellation and pause responses. These checks establish wire behavior, not visual rendering in a running desktop app. The Ray desktop app has not been exercised for this port.

## Deliberate Go differences

- Structs, maps, slices and arrays use `encoding/json` and Ray's `json_string` renderer instead of Symfony VarDumper HTML. JSON tags, exported fields and `json.Marshaler` define conversion. `Raw` and nested table cells use escaped, preformatted JSON. `Debug` uses `%#v` for non-JSON values.
- JSON object ordering, Unicode, slash escaping and HTML-sensitive character escaping follow Go. Invalid JSON and XML return errors instead of PHP's null or raw fallback. XML formatting uses `encoding/xml`, not DOM. UTF-8 is required for text files.
- All fluent operations retain the first error, exposed through `Err`. Later sends on that entry stop. Best-effort network failures are ignored by default. Opt in with `Config.ReportErrors`. Context, conversion and hook failures always propagate. App queries always report errors.
- Clients own state and are safe to share across goroutines. Mutable entry handles are not safe to share concurrently. The package-level `Send` uses one default client. Environment configuration is explicit through `ConfigFromEnv`. Go does not execute PHP config files.
- Timers report monotonic elapsed milliseconds. Symfony's peak heap fields are zero. Error traces are observation-site Go stacks, not throw-site PHP snippets. There is no PHP source-snippet introspection.
- `Pause` returns `ErrStopExecutionRequested` instead of terminating the process. Disabled, gated and limited entries do not poll locks. A cancellable context bounds the wait. The HTTP timeout is two seconds by default, with no cached availability probe, redirects or HTTP proxies.
- Links and image attributes are escaped rather than allowing markup injection or discarding quotes. File URLs use absolute, escaped paths. Source path mapping replaces a matching prefix.
- Go has no default arguments. Pass an empty name or label for defaults. Names use Go initialisms, such as `JSON`, `HTML` and `UUID`. `When`, `TypeName`, `Link` and `Trace` replace PHP spellings. `Pass` is generic and returns the original typed value plus an error.

## Not applicable to this package

Framework integrations and CMS plugins are separate from the framework-agnostic PHP client and are outside this port. This package has no model, job or profile classes. It imports no framework and has no Go module dependencies.

PHP-specific features are omitted: `phpinfo` and INI settings, `invade` private-member access, execution of closure values passed to `send`, deferred exception queues, shutdown rethrows, `catch`, `die` and `rd`, runtime macro registration, PHPStan/Rector rules and the PHP removal script. Use Go functions, ordinary error handling and source tooling. Panics are not caught. Carbon is replaced by `time.Time`. The undocumented `ban` and `charles` messages can be sent as normal strings.
