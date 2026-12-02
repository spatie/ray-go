package ray

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"
)

type counter struct {
	uuid  string
	count int
}
type limit struct{ count, max int }
type timer struct{ start, last time.Time }

func (c *Client) allow(key string) (allowed, notify bool, project string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	project = c.project
	if !c.enabled {
		return
	}
	if l := c.limits[key]; key != "" && l != nil {
		if l.max > 0 && l.count >= l.max {
			return
		}
		l.count++
	}
	now := time.Now()
	first := 0
	for first < len(c.recent) && now.Sub(c.recent[first]) >= time.Second {
		first++
	}
	c.recent = c.recent[first:]
	if c.max >= 0 && c.hits >= c.max || c.perSecond >= 0 && len(c.recent) >= c.perSecond {
		notify = !c.notified
		c.notified = true
		return
	}
	c.notified = false
	c.hits++
	if c.perSecond >= 0 {
		c.recent = append(c.recent, now)
	}
	return true, false, project
}

// Max limits total session requests. A negative value disables the limit.
func (c *Client) Max(max int) { c.mu.Lock(); defer c.mu.Unlock(); c.max = max }

// PerSecond limits requests in a sliding one-second window. A negative value disables it.
func (c *Client) PerSecond(max int) { c.mu.Lock(); defer c.mu.Unlock(); c.perSecond = max }

// ClearRateLimits removes rate limits and resets their counts and notification.
func (c *Client) ClearRateLimits() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.max, c.perSecond, c.hits = -1, -1, 0
	c.recent = nil
	c.notified = false
}

// Limit limits requests from this source location. Nonpositive limits are unlimited.
// The first limit configured at a location is retained for this client's lifetime.
func (e *Entry) Limit(max int) *Entry {
	if e.err != nil {
		return e
	}
	e.limitKey = originKey(e.client.origin())
	e.client.mu.Lock()
	defer e.client.mu.Unlock()
	if e.client.limits[e.limitKey] == nil {
		e.client.limits[e.limitKey] = &limit{max: max}
	}
	return e
}

// Once sends values once from this source location, or limits the next chained request.
func (e *Entry) Once(values ...any) *Entry { return e.Limit(1).Send(values...) }

// Count increments a named counter. An empty name selects a callsite counter.
// All updates to a counter share a UUID, even when using new entry handles.
func (e *Entry) Count(name string) *Entry {
	if e.err != nil {
		return e
	}
	key := "name:" + name
	if name == "" {
		key = "origin:" + originKey(e.client.origin())
	}
	c := e.client
	c.mu.Lock()
	value := c.counters[key]
	if value.uuid == "" {
		value.uuid = newUUID()
	}
	value.count++
	c.counters[key] = value
	c.mu.Unlock()
	message := "Called "
	if name != "" {
		message += "`" + name + "` "
	}
	message += fmt.Sprint(value.count) + " time"
	if value.count != 1 {
		message += "s"
	}
	e.uuid = value.uuid
	return e.SendCustom(message+".", "Count")
}

// CounterValue returns the current value of a named counter.
func (c *Client) CounterValue(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counters["name:"+name].count
}

// ClearCounters resets all named and callsite counters.
func (c *Client) ClearCounters() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters = make(map[string]counter)
}

func measurement(name string, fresh bool, total, lap time.Duration) Payload {
	return payload("measure", map[string]any{"name": name, "is_new_timer": fresh,
		"total_time": float64(total) / float64(time.Millisecond), "time_since_last_call": float64(lap) / float64(time.Millisecond),
		"max_memory_usage_during_total_time": 0, "max_memory_usage_since_last_call": 0})
}

// Measure starts or laps a named monotonic timer. Empty name selects "default".
// Go does not expose Symfony's peak heap measurements, so memory fields are zero.
func (e *Entry) Measure(name string) *Entry {
	if e.err != nil {
		return e
	}
	if name == "" {
		name = "default"
	}
	c := e.client
	c.mu.Lock()
	now := time.Now()
	value, exists := c.timers[name]
	var total, lap time.Duration
	if !exists {
		value.start = now
	} else {
		total, lap = now.Sub(value.start), now.Sub(value.last)
	}
	value.last = now
	c.timers[name] = value
	c.mu.Unlock()
	return e.SendRequest([]Payload{measurement(name, !exists, total, lap)}, nil)
}

// MeasureFunc measures a callback. Panics are not intercepted.
func (e *Entry) MeasureFunc(callback func()) *Entry {
	if e.err != nil {
		return e
	}
	start := time.Now()
	callback()
	elapsed := time.Since(start)
	return e.SendRequest([]Payload{measurement("closure", false, elapsed, elapsed)}, nil)
}

// StopTime forgets a named timer. An empty name forgets all timers.
func (c *Client) StopTime(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if name == "" {
		c.timers = make(map[string]timer)
	} else {
		delete(c.timers, name)
	}
}

// ErrStopExecutionRequested means the user pressed Stop execution in Ray.
// The library returns this error and never terminates the process.
var ErrStopExecutionRequested = errors.New("ray: stop execution requested")

// Pause blocks until Continue, Stop, cancellation, or a best-effort connection failure.
// Disabled and conditionally gated entries do not create or poll locks.
func (e *Entry) Pause() *Entry {
	if e.err != nil || !e.canSend || !e.client.Enabled() {
		return e
	}
	name := newUUID()
	// A suppressed lock request must not start a polling loop.
	c := e.client
	allowed, notify, project := c.allow(e.limitKey)
	if !allowed {
		if notify {
			e.err = c.deliver(e.ctx, Request{UUID: e.uuid, Payloads: []Payload{{Type: "custom", Content: map[string]any{"content": "Rate limit has been reached...", "label": "Rate limit"}, Origin: c.origin()}}, Meta: map[string]any{}})
		}
		return e
	}
	p := payload("create_lock", map[string]any{"name": name})
	p.Origin = c.origin()
	e.err = c.deliver(e.ctx, Request{UUID: e.uuid, Payloads: []Payload{p}, Meta: metadata(project)})
	if e.err != nil {
		return e
	}
	hostname, _ := os.Hostname()
	query := url.Values{"hostname": {hostname}, "project_name": {project}}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			e.err = e.ctx.Err()
			return e
		case <-ticker.C:
			data, err := c.transport.Get(e.ctx, "locks/"+url.PathEscape(name)+"?"+query.Encode())
			if err != nil {
				if e.ctx.Err() != nil {
					e.err = e.ctx.Err()
				} else if c.config.ReportErrors {
					e.err = err
				}
				return e
			}
			var lock struct {
				Active bool `json:"active"`
				Stop   bool `json:"stop_execution"`
			}
			if err := json.Unmarshal(data, &lock); err != nil {
				e.err = err
				return e
			}
			if lock.Stop {
				e.err = ErrStopExecutionRequested
				return e
			}
			if !lock.Active {
				return e
			}
		}
	}
}
