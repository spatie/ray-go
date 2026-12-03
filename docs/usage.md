---
title: Using Ray with Go
weight: 4
---

## Basic output

To display something in Ray, use `Send`. It accepts strings, arrays, structs, maps, and more.

```go
func debug(ctx context.Context) error {
	return ray.Send(ctx, "Hello world").Green().Err()
}
```

Import `context` and `ray "github.com/spatie/ray-go"`. The examples below take a client created with `ray.New(ray.DefaultConfig())`. Return `Err()` at the end of a chain to handle errors.

You can pass as many arguments as you like. They will all be displayed in Ray.

```go
func debugValues(ctx context.Context, client *ray.Client) error {
	return client.Send(ctx, "Hello world", map[string]int{"a": 1, "b": 2}).Err()
}
```

Go values use `encoding/json`. Only exported struct fields are displayed. Use `Debug` for values such as channels that JSON cannot encode.

## Customizing output

Ray has some useful methods that you can use to add more context or differentiate messages from one another.

### Expanding arrays and objects

Use `Expand` to expand a depth or specific keys. `ExpandAll` expands all levels. These methods work with expandable renderers. The desktop app controls native JSON expansion.

```go
func expand(ctx context.Context, client *ray.Client) error {
	return client.Send(ctx, "value").Expand(3).Expand("myKey.nestedKey").Err()
}
```

### Using colors

You can colorize things you send to Ray with `Green`, `Orange`, `Red`, `Blue`, `Purple` or `Gray`.

```go
func color(ctx context.Context, client *ray.Client) error {
	return client.Send(ctx, "this is green").Green().Err()
}
```

### Using sizes

Ray can display things in different sizes. Use `Small` or `Large` to change the size.

```go
func size(ctx context.Context, client *ray.Client) error {
	return client.Send(ctx, "large").Large().Err()
}
```

### Adding a label

You can customize the label displayed next to an item with `Label`.

```go
func label(ctx context.Context, client *ray.Client) error {
	return client.Send(ctx, []string{"John", "Paul", "George", "Ringo"}).Label("Beatles").Err()
}
```

### Displaying a table

You can send a map, struct, array or slice to Ray with `Table`. Pass an empty label to use "Table".

```go
func table(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Table([]string{"John", "Paul", "George", "Ringo"}, "Beatles").Err()
}
```

## Output formats

### Working with JSON

Want to display the JSON representation of a value in Ray? Use `ToJSON`. Use `JSON` if you already have a JSON string. Invalid JSON returns an error.

```go
func jsonOutput(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).ToJSON(map[string]int{"a": 1}).JSON(`{"b":2}`).Err()
}
```

### Working with XML

You can send a valid XML string to Ray with `XML`. It will be displayed as formatted XML.

```go
func xmlOutput(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).XML("<one><two>2</two></one>").Err()
}
```

### Working with dates

You can send a `time.Time` to Ray. `Date` also accepts a pointer to a time, or nil.

```go
func date(ctx context.Context, client *ray.Client) error {
	now := time.Now()
	return client.Entry(ctx).Date(&now).Err()
}
```

### Working with files

You can display the contents of any UTF-8 text file in Ray with `File`.

```go
func file(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).File("somefile.txt").Err()
}
```

### Displaying images

To display an image, call `Image` with a filename, URL or base64-encoded PNG.

```go
func image(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Image("https://placekitten.com/200/300").Err()
}
```

### Displaying a link

You can render a clickable link in Ray with `Link`. Pass an empty label to use the URL.

```go
func link(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Link("spatie.be", "Spatie homepage").Err()
}
```

### Rendering HTML

To render a piece of trusted HTML directly in Ray, use `HTML`.

```go
func htmlOutput(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).HTML("<b>Bold string</b>").Err()
}
```

### Displaying text content

Use `Text` to preserve whitespace and display HTML as text rather than render it.

```go
func text(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Text("<em>this string is html encoded</em>").Err()
}
```

## Inspecting values

### Display the type name of an object

To quickly send the Go type name of a value to Ray, use `TypeName`.

```go
func typeName(ctx context.Context, client *ray.Client, value any) error {
	return client.Entry(ctx).TypeName(value).Err()
}
```

### Showing raw values

Use `Raw` to display values without the specialized boolean, null and date renderers.

```go
func raw(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Raw(true, nil).Err()
}
```

Go does not support PHP's `invade` method or PHP INI inspection. Send the information you need from your own type or the `runtime` package instead.

## Caller and stack trace

### See the caller of a function

Sometimes you want to know where your code is being called. Use `Caller` to see the caller or `Trace` to see the backtrace. Pass an offset and a limit to `Trace`. A limit of zero includes all remaining frames.

```go
func trace(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Caller().Trace(0, 0).Err()
}
```

## Measuring and counting

### Counting execution times

You can display a count of how many times a piece of code was called with `Count`. Pass a name to share a counter, or an empty name to use the callsite.

```go
func count(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Count("first").Err()
}
```

Use `CounterValue` to read the count and `ClearCounters` to reset the counters.

### Measuring performance

You can use `Measure` to display runtime. When called again with the same name, it also displays the time since the previous call. `MeasureFunc` measures a function.

```go
func measure(ctx context.Context, client *ray.Client, work func()) error {
	return client.Entry(ctx).MeasureFunc(work).Err()
}
```

## Limiting output

### Limiting the number of sent payloads

To limit the number of requests sent by a particular callsite, use `Limit`. It works well for debugging loops. Each chained request, including a color or label, counts towards the limit.

```go
func limited(ctx context.Context, client *ray.Client, value any) error {
	return client.Entry(ctx).Limit(3).Send(value).Err()
}
```

### Using a rate limiter

A rate limiter reduces the number of sent requests. Use `Max` to set the total or `PerSecond` to set the number per second. `ClearRateLimits` removes both limits.

```go
func rateLimited(ctx context.Context, client *ray.Client) error {
	client.PerSecond(10)
	return client.Send(ctx, "limited output").Err()
}
```

### Sending a payload once

To only send a payload once from a source location, use `Once`.

```go
func once(ctx context.Context, client *ray.Client, value any) error {
	return client.Entry(ctx).Once(value).Err()
}
```

## Conditional output

### Conditionally showing items

Use `ShowIf` to remove an entry when its condition is false. `RemoveWhen` removes it when its condition is true.

```go
func show(ctx context.Context, client *ray.Client, visible bool) error {
	return client.Send(ctx, "value").ShowIf(visible).Err()
}
```

### Conditionally sending items to Ray

Use `When` to send items only when a condition is true.

```go
func conditional(ctx context.Context, client *ray.Client, enabled bool) error {
	return client.Entry(ctx).When(enabled).Text("sent when enabled").Err()
}
```

## Handling exceptions

### Displaying errors

You can display information about a Go error with `Exception`.

```go
func showError(ctx context.Context, client *ray.Client, err error) error {
	return client.Entry(ctx).Exception(err, map[string]any{"job": "import"}).Err()
}
```

## Updating and removing items

### Updating displayed items

You can update values already displayed in Ray. Keep the returned entry and call `Send` on it.

```go
func update(ctx context.Context, client *ray.Client) error {
	entry := client.Send(ctx, "counting down!")
	for number := 10; number > 0; number-- {
		entry.Send(number)
	}
	return entry.Err()
}
```

### Removing items

To remove an item already displayed in Ray, call `Remove`. Use `Hide` to collapse it instead.

```go
func remove(ctx context.Context, client *ray.Client) error {
	return client.Send(ctx, "will be removed").Remove().Err()
}
```

## Execution control

### Pausing execution

You can pause the current goroutine with `Pause`. Press Continue in Ray to resume. Stop execution returns `ray.ErrStopExecutionRequested`. Return that error to stop your operation. The library does not exit your process.

```go
func pause(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Pause().Err()
}
```

Pass a cancellable context if you want to limit how long to wait.

## Flow helpers

### Returning items

To send something to Ray and return that same value, use `Pass`.

```go
func pass(ctx context.Context, client *ray.Client) (string, error) {
	return ray.Pass(ctx, client, "return value")
}
```

## Custom functions

Use ordinary Go functions instead of PHP macros. `SendCustom` displays custom content and a label.

```go
func custom(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).SendCustom("my custom content", "hey").Err()
}
```

## Managing the Ray app

### Creating a new screen

Use `NewScreen` or `ClearScreen` to create a new screen. Your previous messages are moved to the message archive. Pass an empty name for an unnamed screen.

```go
func screen(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).NewScreen("My debug screen").Err()
}
```

### Showing and hiding the app

You can show and hide the Ray app with `ShowApp` and `HideApp`.

```go
func showApp(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).ShowApp().Err()
}
```

### Enabling and disabling Ray

Use `Enable` and `Disable` to enable and disable sending to Ray for a client.

```go
func enabled(ctx context.Context, client *ray.Client) error {
	client.Enable()
	return client.Send(ctx, "one").Err()
}
```

## Fun stuff

### Displaying a notification

You can use Ray to display a system notification.

```go
func notify(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Notify("This is my notification").Err()
}
```

### Shooting confetti

For those times when success is to be celebrated.

```go
func confetti(ctx context.Context, client *ray.Client) error {
	return client.Entry(ctx).Confetti().Err()
}
```
