# 02 – Streaming Response with Disconnect Handling

The [handler](app.pl) starts the response immediately. It sends three
chunks one second apart. The third carries `more => 0`, then the
handler sends the advertised `x-stream-complete` trailer.

## What if the client leaves?

The handler registers `on_disconnect` to log the departure without reading
the request body. A client can leave during a one-second pause. The timer
finishes and the next `await $send->(...)` fails with `pagi.disconnected`.
The handler stops there, before it can send the trailer.

Each send waits for its middleware too. If an audit fails after the
client leaves, the caller still sees that error.

## Quick Start

Run from the PAGI-Server root with Perl 5.40 or newer and `Future::IO`
installed. The example assumes PAGI Core 0.7 and WWW 0.8.

```bash
perl -Ilib bin/pagi-server --app examples/02-streaming-response/app.pl --port 5000
```

In a second terminal, try a complete response and an early disconnect.

```bash
# Include headers so the final trailer is visible.
curl -N -i http://127.0.0.1:5000/
# => Chunk 1
# => Chunk 2
# => Chunk 3
# => x-stream-complete: 1

# Press Ctrl+C after Chunk 1. Check the server log for "Client left early".
curl -N http://127.0.0.1:5000/
```

## Spec References

Covered by the PAGI specification in the upstream PAGI distribution
(`PAGI::Spec` POD and protocol documents, https://github.com/jjn1056/pagi):

- HTTP events, trailers, disconnect
- Cancellation semantics
