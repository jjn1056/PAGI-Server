# 02 – Streaming Response with Disconnect Handling

The [handler](app.pl) starts the response immediately. It sends three
chunks with `more => 1`, ends the body with `more => 0` and sends the
advertised `x-stream-complete` trailer.

## What if the client leaves?

The handler checks `$scope->{'pagi.connection'}->is_connected` without
reading the request body. If the client leaves during a one-second
pause, the handler lets the pause finish and skips the next send.
It awaits each send in full so a middleware failure still reaches the
caller. It checks again after the final body event before sending trailers.

## Quick Start

Run from the PAGI-Server root with `Future::IO` installed.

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
