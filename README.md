# PAGI-Server

Reference [IO::Async](https://metacpan.org/pod/IO::Async) server for the
**PAGI** specification.

`PAGI::Server` is a reference implementation of a PAGI-compliant HTTP server.
It speaks HTTP/1.1, WebSocket, and Server-Sent Events (with experimental
HTTP/2), and prioritises spec compliance and code clarity over raw
performance — it is the canonical reference for how a PAGI server should
behave.

PAGI is an asynchronous Perl web-application interface in the spirit of
Python's ASGI: an application is a coderef invoked with a `scope`, a `receive`
callback, and a `send` callback. See the
[PAGI distribution](https://github.com/jjn1056/pagi) for the specification
itself.

This development version implements **PAGI Core 0.7** and **WWW 0.8**.
Lifespan stays at 0.3. Applications and middleware built for WWW 0.8
need a server that implements it. There is no runtime negotiation.
See [Upgrading PAGI-Server](UPGRADING.md) before switching.

## Features

- **HTTP/1.1** — full support including chunked encoding, trailers, and
  keep-alive.
- **WebSocket** — RFC 6455, including over HTTP/2 (RFC 8441).
- **Server-Sent Events** — including SSE over HTTP/2.
- **HTTP/2** (experimental) — via `nghttp2`, both `h2` over TLS and `h2c`
  cleartext.
- **TLS** — HTTPS with TLS 1.3 negotiation and optional client certificates.
- **Multi-worker pre-fork** mode with heartbeat-based liveness monitoring.
- **Backpressure** — a `pagi.transport` flow-control handle (buffered amount
  plus high/low watermark callbacks) on HTTP, WebSocket, and SSE scopes.
- **Lifespan protocol** — startup/shutdown hooks with shared application state.
- **Unix domain socket** and multi-listener support (experimental).
- **Request smuggling, Rapid Reset (CVE-2023-44487), and resource-exhaustion
  defenses** out of the box — see
  [`PAGI::Server::Compliance`](lib/PAGI/Server/Compliance.pod).

## Installation

PAGI-Server requires **Perl 5.24+**. Install the dependencies with
[`cpanm`](https://metacpan.org/pod/App::cpanminus):

```bash
cpanm --installdeps .
```

Optional features need extra modules:

```bash
# TLS / HTTPS
cpanm IO::Async::SSL IO::Socket::SSL

# HTTP/2 (experimental)
cpanm Net::HTTP2::nghttp2
```

`Future::IO` is recommended so application code can sleep and do I/O without
coupling to a specific event loop.

Response header validation uses Perl by default. For optional native
validation, build the separate `PAGI::Server::XS` 0.002 distribution from
the repository's `xs/` directory and set `PAGI_SERVER_XS=1` before startup.
An explicit opt-in requires the module to load successfully. Serialization
stays in Perl, and this setting does not enable `Future::XS`.

## Quick start

A PAGI application is an `async sub` that receives `($scope, $receive, $send)`.
Save this as `app.pl`:

```perl
use strict;
use warnings;
use Future::AsyncAwait;

my $app = async sub {
    my ($scope, $receive, $send) = @_;
    die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'http';

    await $send->({
        type    => 'http.response.start',
        status  => 200,
        headers => [ [ 'content-type', 'text/plain' ] ],
    });
    await $send->({
        type => 'http.response.body',
        body => 'Hello from PAGI',
        more => 0,
    });
};

$app;  # the file returns the coderef
```

Application files and `-e` expressions may instead return an already-created
object with a `to_app` method. `pagi-server` calls `to_app` once while
loading and passes only the resulting coderef into connection dispatch:

```perl
use MyApp::Root;

MyApp::Root->new;
```

Run it with the bundled `pagi-server` launcher:

```bash
pagi-server --app app.pl --port 5000
curl http://localhost:5000/
# => Hello from PAGI
```

### Running programmatically

You can also drive `PAGI::Server` directly from your own event loop:

```perl
use IO::Async::Loop;
use PAGI::Server;
use MyApp::Root;

# If you use Future::IO-based libraries, load this BEFORE them:
use Future::IO::Impl::IOAsync;

my $loop   = IO::Async::Loop->new;
my $server = PAGI::Server->new(
    # A native coderef or an instantiated object with to_app.
    app  => MyApp::Root->new,
    host => '127.0.0.1',
    port => 5000,
);

$loop->add($server);
$server->listen->get;  # start accepting connections
```

When passed a provider object directly, `PAGI::Server` calls `to_app` exactly
once during construction and stores only the resulting coderef.
Package-name strings are not providers; instantiate the class first.

## Command-line usage

```
pagi-server [options] [app] [key=value ...]

# Serve a PAGI app file
pagi-server ./app.pl

# Multi-worker, custom port
pagi-server --workers 4 --port 8080 ./app.pl

# Set PAGI_ENV before loading the app
pagi-server -E staging --no-access-log ./app.pl

# HTTPS
pagi-server --ssl-cert cert.pem --ssl-key key.pem ./app.pl

# HTTP/2 over TLS (experimental)
pagi-server --http2 --ssl-cert cert.pem --ssl-key key.pem ./app.pl
```

Run `perldoc pagi-server` for the full list of options (workers, timeouts,
limits, I/O chunk sizes, watermarks, TLS, listeners, and more).

Reads default to 64 KiB and writes to 8 KiB. For many small requests/uploads,
or small requests competing with bulk uploads, try smaller reads and compare
tail latency as well as throughput:

```bash
pagi-server --read-buffer-size 8192 --write-buffer-size 8192 app.pl
```

For bulk downloads, try `--write-buffer-size 65536`; larger chunks can improve
bulk throughput at the expense of competing small requests. These are I/O
chunk lengths, not body limits or backpressure watermarks. See
`perldoc PAGI::Server` (`read_buffer_size` / `write_buffer_size`)
for examples and tradeoffs.

## When the client leaves

Await each read and write. If the client leaves during an upload, the
affected HTTP or SSE receive fails. If the client leaves during a response,
the first interrupted send fails, including on a WebSocket. The Future's
category is `pagi.disconnected` and its first detail is the scope's
`disconnect_reason`. An ordinary client departure needs no error response.

To wait for the end without reading input, a listener can use
`await $scope->{'pagi.connection'}->end_future`. The result is the
reason on an abnormal end and `undef` on a clean one. An application
waiting on its own subscription must arrange to wake that reader and
await cleanup. See [ConnectionState](lib/PAGI/Server/ConnectionState.pm).

## Examples

The [`examples/`](examples/) directory contains progressively more advanced,
runnable applications — minimal HTTP, streaming with disconnect handling,
request-body draining, a WebSocket echo server, an SSE broadcaster,
lifespan/shared-state, extension-aware streaming, TLS introspection, a job
runner, UTF-8 handling, and a backpressure test harness. Each has its own
`README.md`. Start with [`examples/01-hello-http`](examples/01-hello-http/).

The [streaming response](examples/02-streaming-response/),
[SSE broadcaster](examples/05-sse-broadcaster/) and
[job runner](examples/11-job-runner/) use Perl 5.40 signatures.
The job runner shows how a viewer can leave while the job and its
other viewers carry on.

## Documentation

- [`PAGI::Server`](lib/PAGI/Server.pm) — the server class, constructor options,
  and operational notes (`perldoc PAGI::Server`).
- [`pagi-server`](bin/pagi-server) — the command-line launcher
  (`perldoc pagi-server`).
- [`PAGI::Server::Runner`](lib/PAGI/Server/Runner.pm) — application loading and
  server orchestration.
- [`PAGI::Server::Compliance`](lib/PAGI/Server/Compliance.pod) — HTTP/WebSocket
  compliance and the built-in security defenses.
- [`UPGRADING.md`](UPGRADING.md) — changes for existing applications.
- [`Changes`](Changes) — release history.
- [`SECURITY.md`](SECURITY.md) — how to report security issues.

## Relationship to PAGI and PAGI-Tools

PAGI-Server has **no runtime dependency** on other PAGI distributions — the
application runner (`PAGI::Server::Runner`) ships here. Applications
choose their own middleware. **PAGI-Tools** provides routers, endpoints,
middleware and apps. Running `pagi-server` without an app uses
`PAGI::App::Directory` from PAGI-Tools to serve the current directory.
The specification itself lives in the
[**PAGI**](https://github.com/jjn1056/pagi) distribution.

This distribution was split out of the PAGI distribution; its git history is
preserved from the [original repository](https://github.com/jjn1056/pagi).

## Testing

Run the default suite from the repository root:

```sh
prove -lr t
```

Use one opt-in flag for the additional release, integration, stress, and
signal/timing-sensitive tests:

```sh
RELEASE_TESTING=1 prove -lr t
```

These tests can take longer and exercise subprocesses and heavier local loads.
Dependency and platform skips still apply: the connection stress test needs
`hey`. The suites under `t/` run independently of PAGI-Tools.

### Cross-repository stream lifetime checks

The separate loopback test under `xt/` uses PAGI Core from `main` and
PAGI-Tools from `feature/rebuild-headers-and-streams`. That Tools branch
provides the SSE and WebSocket endpoint classes used by the test.
With the dependencies of all three projects installed, run the following
from the PAGI-Server root on Unix. Adjust the sibling checkout paths as needed.

```sh
prove -I../PAGI/lib -I../PAGI-Tools-rebuild/lib -lv xt/tools-send-lifetime.t
```

## License

Copyright (C) John Napiorkowski.

This library is free software; you can redistribute it and/or modify it under
the terms of the [Artistic License 2.0](https://opensource.org/licenses/Artistic-2.0).
