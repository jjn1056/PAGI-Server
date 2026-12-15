# 05 – SSE Broadcaster

The [handler](app.pl) starts an SSE stream, sends two `tick` events
and a `done` event, then ends the stream with `sse.close`.

## What if the client leaves?

The handler checks `$scope->{'pagi.connection'}->is_connected` before
each pause and again before sending. If the client leaves during a pause, the
handler lets the timer finish and returns without another event or
`sse.close`. It awaits any send already in progress, including work
done by middleware. It never needs a second task to read `$receive`.

## Quick Start

Run from the PAGI-Server root. Install `Future::IO` for one-second pauses.
Without it, the handler sends all three events immediately.

```bash
perl -Ilib bin/pagi-server --app examples/05-sse-broadcaster/app.pl --port 5000
```

In a second terminal, subscribe with curl.

```bash
curl -N -v -H "Accept: text/event-stream" http://127.0.0.1:5000/
# => event: tick
# => data: 1
# =>
# => event: tick
# => data: 2
# =>
# => event: done
# => data: finished

# Press Ctrl+C after the first tick to try an early disconnect.
```

Or use the browser console on the same origin. Close the EventSource
on `done` to prevent the browser from reconnecting.

```javascript
const es = new EventSource('http://127.0.0.1:5000/');
es.addEventListener('tick', (e) => console.log('Tick:', e.data));
es.addEventListener('done', (e) => { console.log('Done:', e.data); es.close(); });
es.onerror = () => console.log('Connection lost');
```

## Spec References

Covered by the PAGI specification in the upstream PAGI distribution
(`PAGI::Spec` POD and protocol documents, https://github.com/jjn1056/pagi):

- SSE scope/events
