package PAGI::Server;
use strict;
use warnings;

our $VERSION = '0.003000';

# Future::XS is opt-in: set PAGI_FUTURE_XS=1 (pagi-server: --future-xs) to
# use it. Future uses XS whenever it is installed unless PERL_FUTURE_NO_XS is
# set when Future compiles, so without the opt-in this sets it. That works
# only if PAGI::Server compiles before Future; pagi-server and
# PAGI::Server::Runner load it first. An operator who set PERL_FUTURE_NO_XS
# has decided, and is left alone. The opt-in needs Future::XS 0.16 or later:
# earlier versions warn "lost a sequence Future" (RT #181389).
BEGIN {
    if ($ENV{PAGI_FUTURE_XS}) {
        die <<"END_FUTURE_XS_ERROR" unless eval { require Future::XS; 1 };
PAGI_FUTURE_XS=1 set but Future::XS is not installed.

To install Future::XS:
    cpanm Future::XS

Or unset the PAGI_FUTURE_XS environment variable.
END_FUTURE_XS_ERROR
        my $installed = Future::XS->VERSION;
        die <<"END_FUTURE_XS_VERSION" if version->parse($installed) < version->parse('0.16');
PAGI_FUTURE_XS=1 needs Future::XS 0.16 or later (installed: $installed).

To upgrade Future::XS:
    cpanm Future::XS

Or unset the PAGI_FUTURE_XS environment variable.
END_FUTURE_XS_VERSION
    }
    else {
        $ENV{PERL_FUTURE_NO_XS} //= 1;
    }
}

use parent 'IO::Async::Notifier';

use IO::Async::Listener;
use PAGI::Server::Listener;
use IO::Async::Stream;
use IO::Async::Loop;
use IO::Async::Timer::Periodic;
use IO::Socket::INET;
use Future;
use Future::AsyncAwait;

use Scalar::Util qw(weaken refaddr);
use Time::HiRes ();
use Socket qw(sockaddr_family unpack_sockaddr_in unpack_sockaddr_un AF_UNIX AF_INET);
use POSIX ();
use Fcntl ();

use PAGI::Server::AppNormalizer ();
use PAGI::Server::_Diagnostic ();
use PAGI::Server::Connection;
use PAGI::Server::EventValidator;
use PAGI::Server::JSONLog ();
use PAGI::Server::Protocol::HTTP1;


# Check TLS module availability (cached at load time for banner display)
our $TLS_AVAILABLE;
BEGIN {
    $TLS_AVAILABLE = eval {
        require IO::Async::SSL;
        require IO::Socket::SSL;
        1;
    } ? 1 : 0;
}

sub has_tls { return $TLS_AVAILABLE }

# Check HTTP/2 module availability (cached at load time)
our $HTTP2_AVAILABLE;
BEGIN {
    $HTTP2_AVAILABLE = eval {
        require PAGI::Server::Protocol::HTTP2;
        PAGI::Server::Protocol::HTTP2->available;
    } ? 1 : 0;
}

sub has_http2 { return $HTTP2_AVAILABLE }

# Windows doesn't support Unix signals - signal handling is conditional
use constant WIN32 => $^O eq 'MSWin32';

# Sends a scope may still run once the worker's max_sends_per_turn is spent,
# before one of its sends waits for the loop: a short response, or a chat
# connection's one message, does not queue behind the streams that spent it.
use constant UNHELD_SENDS_PER_SCOPE => 4;

=encoding utf8

=head1 NAME

PAGI::Server - PAGI Reference Server Implementation

=head1 SYNOPSIS

    use IO::Async::Loop;
    use PAGI::Server;

    # If using Future::IO libraries (Async::Redis, SSE->every, etc.)
    # load the IO::Async implementation BEFORE loading them:
    use Future::IO::Impl::IOAsync;

    my $loop = IO::Async::Loop->new;

    my $server = PAGI::Server->new(
        app  => \&my_pagi_app,
        host => '127.0.0.1',
        port => 5000,
    );

    $loop->add($server);
    $server->listen->get;  # Start accepting connections

See L</LOOP INTEROPERABILITY> for details on Future::IO configuration.

=head1 DESCRIPTION

PAGI::Server is a reference implementation of a PAGI-compliant HTTP server.
It supports HTTP/1.1, WebSocket, and Server-Sent Events (SSE) as defined
in the PAGI specification. It prioritizes spec compliance and code clarity
over performance optimization. It serves as the canonical reference for how
PAGI servers should behave.

=head1 PROTOCOL SUPPORT

B<Currently supported:>

=over 4

=item * HTTP/1.1 (full support including chunked encoding, trailers, keepalive)

=item * HTTP/2 (B<experimental> - via nghttp2, h2 over TLS and h2c cleartext)

=item * WebSocket (RFC 6455, including over HTTP/2 via RFC 8441)

=item * Server-Sent Events (SSE, including over HTTP/2)

=back

B<Not yet implemented:>

=over 4

=item * HTTP/3 (QUIC) - Under consideration

=back

For HTTP/2, see L</ENABLING HTTP/2 SUPPORT (EXPERIMENTAL)>.

Over HTTP/1.1, a client that closes its side of the connection (a TCP
half-close, as C<nc -N> does) is taken to have gone, even if it is still
reading: the scope ends with C<client_closed> and no response is written. If
the request and the close arrive together, the application does not run at
all. That is what lets a client's walkout resolve C<end_future> at once.
RFC 9112 S9.6 notes that a half-close does not by itself mean the client has
lost interest in the response, so a client that sends one will get nothing
from this server.

=head1 UNIX DOMAIN SOCKET SUPPORT (EXPERIMENTAL)

B<This feature is experimental.> The API is subject to change in future
releases. Please report issues at L<https://github.com/jjn1056/pagi-server/issues>.

Unix domain sockets provide efficient local communication between a reverse
proxy (nginx, HAProxy, etc.) and PAGI::Server running on the same machine.
They bypass the TCP/IP stack entirely, reducing latency and overhead compared
to connecting over C<127.0.0.1>.

=head2 When to Use Unix Sockets

=over 4

=item * B<Behind a reverse proxy> — nginx or HAProxy on the same host handles
TLS termination, HTTP/2 negotiation, and static files, forwarding dynamic
requests to PAGI over a Unix socket.

=item * B<Benchmarks> — frameworks like TechEmpower FrameworkBenchmarks use
Unix sockets to eliminate network variable from application benchmarks.

=item * B<Microservice IPC> — services on the same host communicate without
network overhead.

=back

B<When NOT to use:> If clients connect over the network (remote browsers,
API consumers), use TCP. Unix sockets only accept connections from processes
on the same machine.

=head2 Basic Usage

B<Programmatic:>

    my $server = PAGI::Server->new(
        app    => $app,
        socket => '/tmp/pagi.sock',
    );

B<CLI:>

    pagi-server --socket /tmp/pagi.sock ./app.pl

B<With workers:>

    pagi-server --socket /tmp/pagi.sock --workers 4 ./app.pl

In multi-worker mode, the parent process creates the Unix socket and all
worker processes inherit the file descriptor via C<fork()>. The kernel
distributes incoming connections across workers.

=head2 How It Works

=over 4

=item 1. On startup, any existing file at the socket path is removed (stale
socket cleanup).

=item 2. The server creates and binds a C<SOCK_STREAM> Unix domain socket
at the specified path using C<IO::Socket::UNIX> (multi-worker) or
C<IO::Async::Listener> with C<< family => 'unix' >> (single-worker).

=item 3. If C<socket_mode> is set, C<chmod()> is called immediately after
binding to set the file permissions.

=item 4. In multi-worker mode, the parent creates the socket before forking.
Workers inherit the listening fd and each runs its own C<IO::Async::Listener>
wrapping the inherited handle.

=item 5. On graceful shutdown (SIGTERM/SIGINT), the socket file is unlinked
by both the single-worker C<shutdown()> path and the multi-worker
C<_initiate_multiworker_shutdown()> path.

=back

=head2 nginx Configuration

B<Basic upstream:>

    upstream pagi_backend {
        server unix:/var/run/myapp/pagi.sock;
        keepalive 32;
    }

    server {
        listen 80;
        server_name myapp.example.com;

        location / {
            proxy_pass http://pagi_backend;

            # Required for upstream keepalive:
            proxy_http_version 1.1;
            proxy_set_header Connection "";

            # Forward client info (since PAGI can't see it over Unix socket):
            proxy_set_header Host $host;
            proxy_set_header X-Real-IP $remote_addr;
            proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
            proxy_set_header X-Forwarded-Proto $scheme;
        }
    }

B<Important:> The C<keepalive> directive is critical for performance. Without
it, nginx opens a new Unix socket connection for every request.
C<proxy_http_version 1.1> and C<proxy_set_header Connection ""> are required
for keepalive to work.

B<With TLS termination at nginx:>

    server {
        listen 443 ssl http2;
        ssl_certificate     /etc/ssl/myapp.crt;
        ssl_certificate_key /etc/ssl/myapp.key;

        location / {
            proxy_pass http://pagi_backend;
            # ... same proxy headers as above
        }
    }

nginx handles TLS and HTTP/2 with clients, then speaks plain HTTP/1.1 to
PAGI over the Unix socket. This is the recommended production pattern.

=head2 Socket Permissions and Security

By default, the socket file inherits permissions from the process umask.
Use C<socket_mode> to set explicit permissions:

    # CLI
    pagi-server --socket /var/run/myapp/pagi.sock --socket-mode 0660 ./app.pl

    # Programmatic
    PAGI::Server->new(
        app         => $app,
        socket      => '/var/run/myapp/pagi.sock',
        socket_mode => 0660,
    );

B<Production recommendations:>

=over 4

=item * B<Use a dedicated directory>, not C</tmp/>. Directories like
C</var/run/myapp/> or C</run/myapp/> prevent symlink attacks and provide
an additional permission layer.

=item * B<Use C<0660> with a shared group.> Create a group (e.g., C<myapp>)
that both the application user and the nginx user belong to:

    sudo groupadd myapp
    sudo usermod -aG myapp www-data    # nginx user
    sudo usermod -aG myapp myappuser   # app user
    sudo mkdir -p /var/run/myapp
    sudo chown myappuser:myapp /var/run/myapp
    sudo chmod 0750 /var/run/myapp

=item * B<Use systemd C<RuntimeDirectory>> for automatic directory management:

    # /etc/systemd/system/myapp.service
    [Service]
    User=myappuser
    Group=myapp
    RuntimeDirectory=myapp
    RuntimeDirectoryMode=0750
    ExecStart=/usr/local/bin/pagi-server \
        --socket /run/myapp/pagi.sock \
        --socket-mode 0660 \
        --workers 4 \
        /opt/myapp/app.pl

systemd creates C</run/myapp/> on service start and cleans it up on stop.

=back

=head2 TLS Over Unix Sockets

TLS can be used over Unix sockets, though this is unusual — normally the
reverse proxy handles TLS termination. When TLS is configured on a Unix
socket listener, the server logs an info-level note suggesting reverse proxy
TLS termination instead.

The combination is allowed because it has legitimate uses (encrypted
inter-container communication, compliance requirements). All major ASGI
servers (Uvicorn, Hypercorn, Granian) also allow it.

=head2 HTTP/2 Over Unix Sockets

h2c (HTTP/2 cleartext) works over Unix sockets. This is useful for gRPC
backends or reverse proxies that support HTTP/2 to upstreams (e.g., Envoy).
Note that nginx does B<not> currently support HTTP/2 to upstream backends
(except for gRPC via C<grpc_pass>).

=head2 Scope Differences

For Unix socket connections, the PAGI scope differs from TCP connections:

=over 4

=item * B<C<client> is absent> — Unix sockets have no peer IP address or
port. The C<client> key is omitted entirely from the scope hashref (not set
to C<undef>). This is spec-compliant: the PAGI specification marks C<client>
as optional.

=item * B<C<server> is C<[$socket_path, undef]>>> — instead of C<[$host, $port]>.

=back

B<Middleware implications:> Any middleware that accesses C<< $scope->{client} >>
must check C<< exists $scope->{client} >> first. For client IP identification
behind a reverse proxy, use C<X-Forwarded-For> or C<X-Real-IP> headers
instead of C<< $scope->{client} >>. The C<PAGI::Middleware::XForwardedFor>
middleware (if available) handles this automatically.

B<Access log:> Unix socket connections log C<unix> as the client IP in the
access log instead of an IP address.

=head2 Stale Socket Cleanup

If a socket file already exists at the configured path (e.g., from a previous
crash), it is automatically removed before binding. This matches the behavior
of Starman, Gunicorn, Uvicorn, and other production servers. The socket file
is also removed during graceful shutdown (SIGTERM/SIGINT).

If the server is killed with SIGKILL (C<kill -9>), the socket file will
B<not> be cleaned up. It will be removed on the next startup.

=head1 MULTI-LISTENER SUPPORT (EXPERIMENTAL)

B<This feature is experimental.> The API is subject to change in future
releases.

A single PAGI::Server instance can listen on multiple endpoints
simultaneously. This is useful for:

=over 4

=item * B<TCP for health checks + Unix socket for app traffic> — load
balancers probe a TCP port while nginx uses the Unix socket.

=item * B<Multiple TCP ports> — serve different interfaces on different ports.

=item * B<Gradual migration> — listen on both old and new ports during
a transition.

=back

=head2 Programmatic API

    my $server = PAGI::Server->new(
        app    => $app,
        listen => [
            { host => '0.0.0.0', port => 8080 },
            { socket => '/tmp/pagi.sock', socket_mode => 0660 },
        ],
    );

Each spec in the C<listen> array is a hashref with either C<< { host, port } >>
for TCP or C<< { socket } >> (with optional C<socket_mode>) for Unix sockets.

B<Note:> Per-listener TLS configuration is not yet supported. TLS is configured
server-wide via the C<ssl> constructor option and applies to all TCP listeners.
Unix socket listeners behind a reverse proxy do not need TLS — the proxy handles
TLS termination.

=head2 CLI

The C<--listen> flag is repeatable. The server auto-detects TCP vs Unix
socket: values containing C<:> are parsed as C<host:port>, everything else
is treated as a Unix socket path.

    # TCP + Unix socket
    pagi-server --listen 0.0.0.0:8080 --listen /tmp/pagi.sock ./app.pl

    # Multiple TCP ports
    pagi-server --listen 0.0.0.0:8080 --listen 0.0.0.0:8443 ./app.pl

    # With workers
    pagi-server --listen 0.0.0.0:8080 --listen /tmp/pagi.sock -w 4 ./app.pl

    # IPv6
    pagi-server --listen [::1]:5000 ./app.pl

C<--listen> is B<mutually exclusive> with C<--host>, C<--port>, and
C<--socket>. C<--socket-mode> applies to all Unix socket listeners when
using C<--listen>.

=head2 How It Works

=over 4

=item * In B<single-worker mode>, one C<IO::Async::Listener> is created per
endpoint. All listeners share the same event loop and connection handler.

=item * In B<multi-worker mode>, the parent process creates all listening
sockets (Unix and TCP) before forking. Workers inherit all file descriptors
and create their own C<IO::Async::Listener> for each inherited socket.

=item * The C<reuseport> option applies only to TCP listeners. Unix socket
listeners always use the shared-socket model (parent creates, workers inherit).

=item * On shutdown, all listeners are stopped and all Unix socket files are
cleaned up.

=back

=head2 Accessors

    $server->port;          # Bound port of first TCP listener, or undef
    $server->socket_path;   # Path of first Unix socket listener, or undef
    $server->listeners;     # Arrayref of all listener specs

=head2 Backward Compatibility

The existing C<host>/C<port> constructor options continue to work exactly
as before. They are internally normalized to a single-element listener
array. The C<socket> option is similarly sugar for a single Unix socket
listener. Only C<listen> enables true multi-listener mode.

=head1 SYSTEMD SOCKET ACTIVATION (EXPERIMENTAL)

B<This feature is experimental.> The API is subject to change in future
releases.

PAGI::Server supports systemd socket activation, which allows systemd to
create and hold listening sockets on behalf of the server. This enables
zero-downtime restarts: when the server is restarted, the kernel continues
to queue incoming connections on the socket without refusing or dropping
them, even during the gap between the old process exiting and the new one
starting.

Benefits of systemd socket activation:

=over 4

=item * B<Zero-downtime restarts> — the kernel queues connections during restarts

=item * B<Atomic permission handling> — systemd creates the socket as root, then drops privileges before exec

=item * B<On-demand activation> — the server is started automatically when the first connection arrives

=back

=head2 Basic Setup

Create two systemd unit files: a C<.socket> unit that describes the socket,
and a C<.service> unit for the server itself.

B<TCP socket (C</etc/systemd/system/pagi.socket>):>

    [Unit]
    Description=PAGI Application Socket

    [Socket]
    ListenStream=0.0.0.0:8080
    Accept=no

    [Install]
    WantedBy=sockets.target

B<Unix socket (C</etc/systemd/system/pagi.socket>):>

    [Unit]
    Description=PAGI Application Socket

    [Socket]
    ListenStream=/run/pagi/app.sock
    SocketMode=0660
    SocketUser=www-data
    SocketGroup=www-data
    Accept=no

    [Install]
    WantedBy=sockets.target

B<Service unit (C</etc/systemd/system/pagi.service>):>

    [Unit]
    Description=PAGI Application Server
    Requires=pagi.socket

    [Service]
    User=www-data
    ExecStart=/usr/local/bin/pagi-server -E production ./app.pl
    Restart=on-failure

    [Install]
    WantedBy=multi-user.target

C<Accept=no> is B<required>. PAGI::Server accepts connections itself via
C<IO::Async>; systemd must not accept on its behalf.

=head2 How Auto-Detection Works

When PAGI::Server starts, it checks the C<LISTEN_FDS> and C<LISTEN_PID>
environment variables set by systemd. If C<LISTEN_PID> matches the current
process PID, the server inspects each inherited file descriptor (starting at
fd 3) with C<getsockname()> to determine its address.

Each inherited socket is then matched against the configured listeners. For
example, if you configure C<< port => 8080 >> and systemd has a socket bound
to C<0.0.0.0:8080>, PAGI::Server will use the inherited fd instead of
creating a new socket.

The same application code works identically with or without systemd:

    # Without systemd: PAGI::Server binds the socket itself
    # With systemd:    PAGI::Server inherits the socket from systemd
    my $server = PAGI::Server->new(
        app  => $app,
        host => '0.0.0.0',
        port => 8080,
    );

After reading the inherited fds, PAGI::Server removes C<LISTEN_FDS>,
C<LISTEN_PID>, and C<LISTEN_FDNAMES> from the environment (per the
C<sd_listen_fds(3)> specification), so child processes do not re-inherit them.

=head2 Unix Socket Cleanup

Normally, PAGI::Server unlinks its Unix socket file on shutdown. For
systemd-activated Unix sockets, the socket file is B<not> unlinked because
systemd owns the socket and will recreate it for the next activation.

=head1 FD REUSE INTERNALS (EXPERIMENTAL)

B<This feature is experimental.> The API is subject to change in future
releases.

PAGI::Server uses a C<PAGI_REUSE> environment variable to pass inherited
listening socket file descriptors to re-exec'd processes during hot restart
(see L</HOT RESTART (EXPERIMENTAL)>). This mechanism also supports systemd
socket activation (see L</SYSTEMD SOCKET ACTIVATION (EXPERIMENTAL)>).

=head2 PAGI_REUSE Format

The variable is a comma-separated list of C<addr:port:fd> entries:

    # TCP listeners
    PAGI_REUSE=127.0.0.1:8080:3,0.0.0.0:8443:4

    # Unix socket listeners
    PAGI_REUSE=unix:/run/pagi/app.sock:5

    # Mixed
    PAGI_REUSE=0.0.0.0:8080:3,unix:/run/pagi/app.sock:4

Each entry encodes the address the socket is bound to and the file descriptor
number to use.

=head2 Fd Matching

When starting, C<_collect_inherited_fds()> parses C<PAGI_REUSE> and/or
C<LISTEN_FDS>, building a table of C<< address => fd >> pairs. During
C<listen()>, each configured listener looks up its own address in the table.
If a match is found, the existing fd is used instead of calling C<bind()> and
C<listen()>. This allows the kernel's accept queue to be preserved across
restarts.

=head2 File Descriptor Inheritance

Listening sockets are close-on-exec (C<FD_CLOEXEC>), whether the server
created them or adopted them from C<PAGI_REUSE> or C<LISTEN_FDS>: Perl sets
the flag on every descriptor above C<$^F> that it opens. So a process the
application starts (C<system>, a piped C<open>, backticks) does not hold the
server's address: when the server stops, clients are refused rather than
left waiting, and the server can be started again at once. Forked workers
share the sockets as before, since C<fork> keeps every descriptor.

Hot restart is the one hand-over across C<exec()>: the forked process that
becomes the new master clears C<FD_CLOEXEC> on each listening socket just
before it execs, and the new master adopts them from C<PAGI_REUSE>.

=head1 HOT RESTART (EXPERIMENTAL)

B<This feature is experimental.> The API and signal behaviour are subject
to change in future releases.

Deploying new code normally requires a server restart. During that restart
there is a gap — however brief — where the listening socket is closed and
incoming connections are dropped. Hot restart eliminates this gap by having
the old master fork and exec a brand-new master process that B<inherits> the
already-open listening sockets. Both the old master and the new master serve
requests during the transition; clients never see a refused connection.

=head2 How It Works

=over 4

=item 1.

An admin sends C<SIGUSR2> to the running master: C<kill -USR2 E<lt>master_pidE<gt>>

=item 2.

The old master sets C<PAGI_REUSE> (encoding each listening socket fd) and
C<PAGI_MASTER_PID> (its own PID) in the environment, then calls C<fork()>
followed immediately by C<exec()> of the original C<pagi-server> command
(reconstructed from C<PAGI_ARGV>).

=item 3.

The new master starts, finds the inherited file descriptors via C<PAGI_REUSE>,
and reuses the existing listening sockets rather than calling C<bind()>/C<listen()>
again. The kernel's accept queue is preserved — no connections are dropped.

=item 4.

The new master spawns its worker pool and waits for each worker to complete
the lifespan startup handshake (heartbeat).

=item 5.

Once all workers are healthy, the new master sends C<SIGTERM> to the old
master (read from C<PAGI_MASTER_PID>).

=item 6.

The old master receives C<SIGTERM>, finishes in-flight requests within its
shutdown timeout, and exits cleanly.

=back

=head2 HUP vs USR2

    HUP   — Rolling worker restart. Workers are replaced one by one.
             Code loaded at master startup (middleware, startup modules)
             is NOT reloaded. Use for: config changes picked up per-worker.

    USR2  — Full master re-exec. Everything reloaded from disk including
             the perl binary, all modules, middleware stack. Use for:
             code deploys, Perl upgrades, PAGI::Server upgrades.

=head2 Deploy Workflow

    # Deploy new code
    rsync -a ./lib/ /opt/myapp/lib/

    # Hot restart (zero downtime)
    kill -USR2 $(cat /var/run/myapp/pagi.pid)

    # Verify (optional)
    curl http://localhost:8080/health

=head2 systemd Unit File

    [Service]
    Type=forking
    PIDFile=/var/run/myapp/pagi.pid
    ExecStart=/usr/local/bin/pagi-server \
        --host 0.0.0.0 --port 8080 \
        --workers 4 --pid /var/run/myapp/pagi.pid \
        --daemonize /opt/myapp/app.pl
    ExecReload=/bin/kill -USR2 $MAINPID
    KillMode=process

=head2 Failure Handling

The design ensures the old master never stops until the new master explicitly
sends C<SIGTERM>:

=over 4

=item * B<Fork failure> — The old master logs the error and continues serving.
No new master is started.

=item * B<Exec failure, or a new master that fails to start> — The new
master exits without sending C<SIGTERM> (the redeployed application doesn't
compile, say). The old master, which watches it, logs C<Hot restart failed>
at error level, keeps serving with its pid file, and accepts the next
C<SIGUSR2>.

=item * B<Workers fail lifespan startup> — The new master exits without
sending C<SIGTERM>, and the old master handles it as above.

=back

=head2 PERL5LIB and Module Paths

When the new master is C<exec>'d it inherits the process environment, but
B<not> any C<-I> flags that were on the original command line. If your
application uses C<-Ilib>, ensure C<PERL5LIB> is set in the environment or
in the systemd unit file so the re-exec'd process can find your modules.
Alternatively, use the C<--lib> flag (C<pagi-server --lib ./lib ./app.pl>),
which is captured in C<PAGI_ARGV> and replayed on re-exec.

=head1 WINDOWS SUPPORT

B<PAGI::Server does not support Windows.>

The server relies on Unix-specific features that are not available on Windows:

=over 4

=item * B<Unix signals> - SIGTERM, SIGINT, SIGHUP for graceful shutdown and worker management

=item * B<fork()> - Multi-worker mode requires real process forking, not thread emulation

=item * B<IO::Async internals> - The event loop has Unix-specific optimizations

=back

For Windows development, consider using WSL (Windows Subsystem for Linux) to
run PAGI::Server in a Linux environment. The PAGI specification and middleware
components can still be developed and unit-tested on Windows, but the reference
server implementation requires a Unix-like operating system.


=head1 CONSTRUCTOR

=head2 new

    my $server = PAGI::Server->new(%options);

Creates a new PAGI::Server instance. Options:

=over 4

=item app => $app (required)

Either a PAGI application coderef with signature
C<async sub ($scope, $receive, $send)> or an instantiated application-provider
object implementing C<to_app>. A provider is normalized exactly once during
construction, and C<to_app> must return a coderef. Package-name strings are not
providers. C<configure(app =E<gt> $app)> applies the same normalization rules.
Only the normalized coderef is retained for per-connection dispatch.

=item host => $host

Bind address (IP address or hostname). Default: C<'127.0.0.1'>

The default binds only to the loopback interface, accepting connections only
from localhost. This is B<intentionally secure by default> - development
servers won't accidentally be exposed to the network.

B<Common values:>

    '127.0.0.1'      - Localhost only (default, secure for development)
    '0.0.0.0'        - All IPv4 interfaces (required for remote access)
    '::'             - All IPv6 interfaces (may also accept IPv4)
    '192.168.1.100'  - Specific interface only

B<For headless servers or production deployments> where remote clients need
to connect, bind to all interfaces:

    my $server = PAGI::Server->new(
        app  => $app,
        host => '0.0.0.0',
        port => 8080,
    );

B<Security note:> When binding to C<0.0.0.0>, ensure appropriate firewall
rules are in place. For production, consider a reverse proxy (nginx, etc.)

=item port => $port

Bind port. Default: 5000

=item socket => $path

B<Experimental.> Unix domain socket path for listening instead of TCP host:port.
B<Mutually exclusive> with C<host>, C<port>, and C<listen>.
See L</UNIX DOMAIN SOCKET SUPPORT (EXPERIMENTAL)> for details.

    my $server = PAGI::Server->new(
        app    => $app,
        socket => '/tmp/pagi.sock',
    );

=item socket_mode => $mode

Set file permissions on the Unix domain socket after creation. The value
should be a numeric mode (e.g., C<0660>). If not specified, the socket
inherits the default permissions from the process umask. Silently ignored
if C<socket> is not set.

    my $server = PAGI::Server->new(
        app         => $app,
        socket      => '/tmp/pagi.sock',
        socket_mode => 0660,
    );

=item listen => \@specs

B<Experimental.> Array of listener specifications for multi-endpoint listening.
Each spec is a hashref with either C<< { host, port } >> for TCP or
C<< { socket, socket_mode } >> for Unix domain sockets.
B<Mutually exclusive> with C<host>, C<port>, C<socket>, and C<socket_mode>.
See L</MULTI-LISTENER SUPPORT (EXPERIMENTAL)> for details.

    my $server = PAGI::Server->new(
        app    => $app,
        listen => [
            { host => '0.0.0.0', port => 8080 },
            { socket => '/tmp/pagi.sock', socket_mode => 0660 },
        ],
    );

=item ssl => \%config

Optional TLS/HTTPS configuration. B<Requires additional modules> - see
L</ENABLING TLS SUPPORT> below.

Configuration keys:

=over 4

=item cert_file => $path

Path to the SSL certificate file (PEM format).

=item key_file => $path

Path to the SSL private key file (PEM format).

=item ca_file => $path

Optional path to CA certificate for client verification.

=item verify_client => $bool

If true, require and verify client certificates.

=item min_version => $version

Minimum TLS version -- a B<floor>, not a pin: the server negotiates the highest
version the client also supports at or above this. Default: C<'TLSv1_2'> (so
TLS 1.3 is used with modern clients). Options: C<'TLSv1_2'>, C<'TLSv1_3'>.

=item cipher_list => $string

OpenSSL cipher list. Default uses modern secure ciphers.

=back

Example:

    my $server = PAGI::Server->new(
        app => $app,
        ssl => {
            cert_file => '/path/to/server.crt',
            key_file  => '/path/to/server.key',
        },
    );

=item disable_tls => $bool

Force-disable TLS even if ssl config is provided. Useful for testing
TLS configuration parsing without actually enabling TLS. Default: false.

=item extensions => \%extensions

Extensions to advertise (e.g., { fullflush => {} })

=item access_log => $filehandle | undef

Access log filehandle. Default: STDERR

One line per request: each HTTP/1.1 request, and each HTTP/2 stream, written
when the stream closes. The server's own refusals are logged too. An HTTP/2
stream the client resets before any response logs no status (C<->, or
C<null> in C<json>).

Set to C<undef> to disable access logging entirely. This eliminates
per-request I/O overhead, improving throughput by 5-15% depending on
workload. Useful for benchmarking or when access logs are handled
externally (e.g., by a reverse proxy).

    # Disable access logging
    my $server = PAGI::Server->new(
        app        => $app,
        access_log => undef,
    );

=item access_log_format => $format_or_preset

Access log format string or preset name. Default: C<'json'> when
C<log_format> is C<json>, otherwise C<'clf'>.

Named presets:

    clf      - PAGI default: IP, timestamp, method/path, status, duration
    combined - Apache combined: adds Referer and User-Agent
    common   - Apache common: adds response size
    tiny     - Minimal: method, path, status, duration
    json     - One JSON object per request (see below)

C<json> writes these keys in order: C<time> (RFC 3339 UTC with
milliseconds), C<client>, C<method>, C<path>, C<query> (C<""> when absent),
C<protocol> (C<HTTP/1.1>, C<HTTP/2>), C<status> (C<null> when no response
started), C<size> (bytes), C<duration> (seconds), C<referer> and
C<user_agent> (C<null> when absent), C<pid>, and C<worker> in a multi-worker
child. Path, query and header values are raw request bytes: a value that is
valid UTF-8 is decoded; any other value keeps each byte as one code point, so
the original bytes can be recovered. Like C<< log_format => 'json' >>, the
C<json> preset requires L<Cpanel::JSON::XS> and dies without it.

    {"time":"2026-09-29T23:41:07.129Z","client":"127.0.0.1","method":"GET","path":"/boom","query":"","protocol":"HTTP/1.1","status":500,"size":21,"duration":0.001234,"referer":null,"user_agent":"curl/8.7.1","pid":48213,"worker":2}

Custom format strings use Apache-style atoms. See L</ACCESS LOG FORMAT>.

    my $server = PAGI::Server->new(
        app               => $app,
        access_log_format => 'combined',
    );

=item log_format => 'text' | 'json'

The shape of the server's diagnostics. Default: C<'text'>. C<pagi-server>
chooses by mode instead: C<json> in production, C<text> otherwise (see
L<PAGI::Server::Runner>).

B<C<json> requires L<Cpanel::JSON::XS>.> A JSON line is written for every
event and every request, and the pure-Perl encoders cost about thirty times a
text line, so JSON is not offered without the XS encoder. Without it,
C<< log_format => 'json' >> (or C<--log-format json>) dies at construction
with C<log_format 'json' requires Cpanel::JSON::XS, which is not installed>,
and C<pagi-server> in production mode falls back to C<text> and says so in
the startup banner (C<log_format  text (install Cpanel::JSON::XS for JSON
lines)>). Install it with C<cpanm Cpanel::JSON::XS>.

C<text> writes each message as a bare line on C<STDERR>, as the server always
has. C<json> writes one JSON object per line on C<STDERR>, keys in this order:
C<time> (RFC 3339 UTC with milliseconds), C<level>, C<category>, C<message>,
C<pid>, C<worker> (only in a multi-worker child), C<notes> (only on the startup
banner):

    {"time":"2026-09-29T23:41:07.123Z","level":"error","category":"PAGI::Server::Connection","message":"PAGI application error: the database is on fire","pid":48211}

In C<json>, a worker's messages are bare and carry C<worker>; in C<text> they
carry the C<Worker N (pid):> prefix. C<log_format> decides what events look
like; C<logger> decides where they go, so a custom C<logger> receives events in
this shape and replaces the built-in writer.

It also sets the default C<access_log_format>: C<json> under C<json>, C<clf>
otherwise.

Not everything on C<STDERR> is the server's: the compile-time Future::XS
errors (C<PAGI_FUTURE_XS=1> without Future::XS installed, or with one older
than 0.16), the runner's argument warnings, Perl's own C<die> output when startup
fails, and C<warn>s from application code stay plain text. A JSON stream may
therefore hold an occasional text line, most likely at startup.

The startup banner follows the format: in C<text> it is the aligned block, one
line per event; in C<json> it is one C<info> event whose C<message> is the
first line and whose C<notes> hold the rest:

    {"time":"...","level":"info","category":"PAGI::Server","message":"PAGI::Server 0.003000 listening on http://0.0.0.0:5000/ with 4 workers (shared-socket)","pid":48211,"notes":{"serving":"./app.pl","mode":"production (no tty)","loop":"Poll, max_conn 1000/worker, http2 available, tls available, future_xs off"}}

Cannot be changed with C<configure>.

B<CLI:> C<--log-format json>

=item log_level => $level

Controls the verbosity of server log messages. Default: 'info'

Valid levels (from least to most verbose):

=over 4

=item * B<error> - Only errors (application errors, fatal conditions)

=item * B<warn> - Warnings and errors (connection issues, timeouts)

=item * B<info> - Informational messages and above (startup, shutdown, worker spawning)

=item * B<debug> - Everything (verbose diagnostics, frame-level details)

=back

    my $server = PAGI::Server->new(
        app       => $app,
        log_level => 'debug',  # Very verbose
    );

B<CLI:> C<--log-level debug>

C<log_level> is the only control over how much the server says. In
multi-worker mode it governs the workers as well as the master: a worker's
messages carry a C<Worker N (pid):> prefix, and an unprefixed line is the
master's.

=item logger => $coderef

Where the server's own diagnostics go. Receives one hashref per message:

    PAGI::Server->new(
        app    => $app,
        logger => sub {
            my ($event) = @_;   # { level, message, category, pid, ... }
            $log_dispatch->log(
                level   => $event->{level} eq 'fatal' ? 'critical' : $event->{level},
                message => "[$event->{category}] $event->{message}",
            );
        },
    );

C<level> is one of C<debug>, C<info>, C<warn>, C<error>, C<fatal> -- the five
L<PSGI> and Rack settled on. C<message> carries no trailing newline.
C<category> names the emitting class: C<PAGI::Server> for lifecycle events,
C<PAGI::Server::Connection>, C<PAGI::Server::ConnectionState> and
C<PAGI::Server::TransportState> for per-connection diagnostics. C<pid> is the
emitting process. C<worker> is the worker number, present only in a
multi-worker child. C<notes> is present only on the startup banner under
C<< log_format => 'json' >>: an arrayref of C<[label, text]> pairs in banner
order. Under C<< log_format => 'text' >> a worker's C<message> carries the
C<Worker N (pid):> prefix; under C<json> it does not.

A coderef rather than a logging object on purpose: frameworks disagree about
level names -- Log::Dispatch has no C<fatal> and silently discards a message
sent at that level -- so the closure is where the translation belongs:

    use Log::Dispatch;

    my $log = Log::Dispatch->new(outputs => [
        ['Screen', min_level => 'debug',   newline => 1],
        ['File',   min_level => 'warning', newline => 1,
                   filename  => '/var/log/pagi/server.log', mode => 'append'],
    ]);

    my %LEVEL = (fatal => 'critical');   # Log::Dispatch is syslog-named

    PAGI::Server->new(
        app       => $app,
        log_level => 'debug',
        logger    => sub {
            my ($event) = @_;
            $log->log(
                level   => $LEVEL{ $event->{level} } // $event->{level},
                message => "[$event->{category}] $event->{message}",
            );
        },
    );

Note the two thresholds doing different jobs. C<log_level> is the server's:
below it, nothing reaches the sink at all. C<min_level> on each output is the
operator's: the screen takes everything, the file takes problems only. The
server's threshold is a floor, not a policy.

C<< examples/13-custom-logging >> is a runnable version of this. For JSON
lines no sink is needed: see L</log_format>. If you only want the diagnostics in a file rather than
reshaped, C<< pagi-server --error-log FILE >> does that without a runner script.

Default: under C<< log_format => 'text' >>, emit C<< $event->{message} >> to
C<STDERR> with a trailing newline, which is what the server did before the
destination was replaceable; under C<json>, the JSON line described in
L</log_format>. Messages below C<log_level> never reach the sink at all.

B<This logger is deliberately not published into the request scope.> It is
the operator's channel, filtered by the operator's C<log_level>; an
application's diagnostics should not disappear because someone set
C<--log-level error> to quiet the server down. Applications and middleware
have their own arrangements -- see L<PAGI::Tools> -- and a runner that wants
one destination for both can pass the same coderef to each.

=item quiet => $bool

B<Deprecated.> A spelling of C<< log_level => 'error' >>, kept so existing
callers keep working. An explicit C<log_level> wins when both are supplied.

In earlier releases this suppressed everything below C<error> B<regardless
of> C<log_level>, and workers were started with it set -- so
C<--log-level debug> combined with C<--workers> reported nothing from the
processes actually serving traffic. Use C<< log_level => 'error' >> instead.

B<CLI:> C<-q>, C<--quiet>

=item workers => $count

Number of worker processes for multi-worker mode. Default: 0 (single process mode).

When set to a value greater than 0, the server uses a pre-fork model: it spawns
C<$count> independent worker processes, each with its own event loop, and each
running the C<lifespan> startup/shutdown cycle independently.

B<Workers do not share memory.> Each worker is a separate process. Anything your
application keeps in memory -- a cache, a counter, a registry, an open database
handle, a pub/sub hub stored in C<< $scope->{state} >> -- exists once B<per
worker> and does not propagate to the others. This is inherent to C<fork>, and it
is exactly how the wider async ecosystem behaves: gunicorn/uvicorn workers, and
processes on separate hosts, are isolated the same way.

The practical consequences:

=over 4

=item * A B<stateless> application -- or one whose shared state lives in an
external store such as a database or Redis -- scales across workers with no
special handling. This is the common case.

=item * An application that relies on B<in-memory shared state> will see it
diverge: each worker holds its own copy, and a value written by one worker is
invisible to the rest. Open per-worker resources (database connections and the
like) in the C<lifespan> startup -- which runs in each worker -- rather than
before calling C<run()>.

=item * To share B<events> across workers -- one worker publishes, handlers on
every worker receive -- you need an external broker, not in-memory state. See
L<PAGI::Middleware::Channels>; its Redis backend is the cross-process layer, the
same role Django Channels' channel layer plays for ASGI.

=back

The same boundary applies when you scale to multiple B<nodes> (for example
Kubernetes pods): nothing in process memory crosses it. In-memory state is
single-process; anything that must be shared has to live outside the process.

=item listener_backlog => $number

Value for the listener queue size. Default: 2048

When in multi worker mode, the queue size for those workers inherits
from this value.

B<Which process consumes it:> the listening process -- the parent in
traditional (shared-socket) mode, or each worker in C<reuseport> mode. In
both cases it's the master's configured value being read at
socket-creation time, not an independently configurable per-worker
option.

=item reuseport => $bool

Enable SO_REUSEPORT mode for multi-worker servers. Default: 0 (disabled).

When enabled, each worker process creates its own listening socket with
SO_REUSEPORT, allowing the kernel to load-balance incoming connections
across workers. This can reduce accept() contention and improve p99
latency under high concurrency.

B<Traditional mode (reuseport=0):> Parent creates one socket before forking,
all workers inherit and share that socket. Workers compete on a single
accept queue (potential thundering herd).

B<Reuseport mode (reuseport=1):> Each worker creates its own socket with
SO_REUSEPORT. The kernel distributes connections across sockets, each
worker has its own accept queue (reduced contention).

B<Platform notes:>

=over 4

=item * B<Linux 3.9+>: Full kernel-level load balancing. Recommended for high
concurrency workloads.

=item * B<macOS/BSD>: SO_REUSEPORT allows multiple binds but does NOT provide
kernel load balancing. May actually decrease performance compared to shared
socket mode. Use with caution - benchmark before deploying.

=back

B<Which process consumes it:> read by the parent to decide whether to
create one shared listening socket or let each worker create its own;
each worker then acts on this same master-configured value when creating
its own socket. It is not an independently configurable per-worker
option.

=item max_receive_queue => $count

Maximum number of messages that can be queued in the WebSocket receive queue
before the connection is closed. This is a DoS protection mechanism.

B<Unit:> Message count (not bytes). Each WebSocket text or binary frame counts
as one message regardless of size.

B<Default:> 1000 messages

B<When exceeded:> The server sends a WebSocket close frame with code 1008
(Policy Violation) and reason "Message queue overflow", then closes the
connection.

This value is also advertised to the application as the C<max_receive_queue>
key on the websocket scope, per L<PAGI::Spec::Www/"WebSocket Scope"> --
always present, since this cap is always enforced.

B<Tuning guidelines:>

=over 4

=item * B<Memory impact:> Each queued message holds the full message payload.
With default of 1000 messages and average 1KB messages, worst case is ~1MB
per slow connection.

=item * B<Workers:> Total memory risk = workers × max_connections × max_receive_queue × avg_message_size.
For 4 workers, 100 connections each, 1000 queue, 1KB average = 400MB worst case.

=item * B<Fast consumers:> If your app processes messages quickly, the queue
rarely grows. Default of 1000 is generous for most applications.

=item * B<Slow consumers:> If your app does expensive processing per message,
consider lowering to 100-500 to limit memory exposure.

=item * B<High throughput:> If you have trusted clients sending rapid bursts,
you may increase to 5000-10000, but monitor memory usage.

=back

B<CLI:> C<--max-receive-queue 500>

=item max_disconnect_receives => $count

Maximum number of C<receive()> calls, on one scope, that the server will
answer with a synthesized disconnect event before failing them instead.

HTTP and SSE repeat their disconnect event after a clean end.
After an abnormal end their reads fail with C<pagi.disconnected> and
do not count against this limit. WebSocket reads repeat the disconnect
event for either outcome. An application that loops on C<receive()> without ever checking for
the event therefore never yields: the server answers each call from an
already-resolved Future, the event loop never turns, and every other
connection the process is serving is starved.

B<Default:> 100 answers per scope

B<What counts:> only calls the server answers by B<synthesizing> the
disconnect event, i.e. calls made after the scope ended. The scope's one
queued disconnect event, and every C<receive()> that was already pending
when the disconnect was detected, are ordinary deliveries and are not
counted. The count is per scope -- one HTTP/1.1 request, upgrade or stream,
or one HTTP/2 stream -- and never resets.

B<When exceeded:> the C<receive()> Future fails with

    receive() called 101 times after the scope ended; the application is not
    checking for it (PAGI::Server max_disconnect_receives=100)

which, inside an C<async sub>, raises in the application. One error line is
logged for the scope, naming the scope type and the transport; later calls
on the same scope fail silently.

B<Example:>

    # Let a slow-draining application make 1000 such calls
    my $server = PAGI::Server->new(
        app                     => $app,
        max_disconnect_receives => 1000,
    );

B<CLI:> C<--max-disconnect-receives 1000>

B<Spec note:> this cap is the bound the spec allows.
L<PAGI::Spec::Www/"Meaning per scope">, under "Receiving after the scope's
end", lets a server bound how many receives it answers with the scope's end
and fail the receive past that bound, leaving the number and its default to
the server to choose and document. Set it to C<0> for unbounded re-delivery.
See L<PAGI::Server::Compliance/"PAGI SPECIFICATION RULINGS">.

=item max_ws_frame_size => $bytes

Maximum size in bytes for a single WebSocket frame payload. When a client
sends a frame larger than this limit, the connection is closed with a
protocol error.

B<Unit:> Bytes

B<Default:> 65536 (64KB) - matches Protocol::WebSocket default

B<When exceeded:> The server closes the connection. The error is logged as
"PAGI connection error: Payload is too big."

This value is also advertised to the application as the C<max_frame_size>
key on the websocket scope, per L<PAGI::Spec::Www/"WebSocket Scope">, when
enforced. Set to C<0> to disable the limit; the scope then omits
C<max_frame_size> rather than advertising a cap that isn't enforced.

B<Tuning guidelines:>

=over 4

=item * B<Small messages:> For chat apps or control messages, default 64KB is plenty.

=item * B<File uploads:> For binary data transfer via WebSocket, increase to 1MB-16MB
depending on expected file sizes.

=item * B<Memory impact:> Each connection can buffer up to max_ws_frame_size bytes
during frame parsing. High values increase memory per connection.

=item * B<DoS protection:> Lower values limit memory exhaustion from malicious clients
sending oversized frames.

=back

B<CLI:> C<--max-ws-frame-size 1048576>

=item max_connections => $count

Maximum number of concurrent connections before returning HTTP 503.
B<Default: 1000> (same as Mojolicious).

When at capacity, new connections receive a 503 Service Unavailable
response with a Retry-After header. This prevents resource exhaustion
under heavy load.

B<Which process consumes it:> in multi-worker mode, each worker enforces
this limit independently against its own accepted connections -- it is a
per-worker cap, not a total shared across all workers. C<workers>
workers each configured with C<max_connections> => N gives an effective
ceiling of roughly C<workers * N> connections across the whole server.

B<Example:>

    my $server = PAGI::Server->new(
        app             => $app,
        max_connections => 5000,  # Higher limit for production
    );

B<CLI:> C<--max-connections 5000>

B<Monitoring:> Use C<< $server->connection_count >> and
C<< $server->effective_max_connections >> to monitor usage.

B<Production Tuning:>

For high-traffic production deployments, you'll likely want to increase
this value. The optimal setting depends on your workload, available
memory, and system file descriptor limits.

I<Linux - Check and increase file descriptor limits:>

    # Check current limits
    ulimit -n           # Soft limit (per-process)
    cat /proc/sys/fs/file-max  # System-wide limit

    # Increase for current session
    ulimit -n 65536

    # Permanent: add to /etc/security/limits.conf
    *  soft  nofile  65536
    *  hard  nofile  65536

    # Or for systemd services, in your unit file:
    [Service]
    LimitNOFILE=65536

I<macOS - Check and increase file descriptor limits:>

    # Check current limits
    ulimit -n           # Soft limit
    sysctl kern.maxfilesperproc  # Per-process max

    # Increase for current session
    ulimit -n 65536

    # Permanent: add to /etc/launchd.conf or use launchctl
    sudo launchctl limit maxfiles 65536 200000

I<Rule of thumb:> Set C<max_connections> to roughly 80% of your file
descriptor limit to leave headroom for database connections, log files,
and other resources.

=item read_buffer_size => $bytes

Maximum chunk length requested for a stream read, in bytes.
Default: 65536 (64 KiB). CLI: C<--read-buffer-size BYTES>.

Larger reads can improve throughput for large uploads by moving more data per
I/O operation. Under load they can also increase transient memory use and the
latency of small requests competing with those uploads. For many small requests
or small uploads, especially when tail latency matters, compare the default
with 8192 (8 KiB) on your actual traffic. Smaller reads are a tuning choice,
not a promise of higher tiny-GET throughput.

=item write_buffer_size => $bytes

Maximum chunk length offered for a stream write, in bytes.
Default: 8192 (8 KiB). CLI: C<--write-buffer-size BYTES>.

For bulk downloads, try 65536 (64 KiB). Larger writes can improve bulk
throughput while reducing the capacity available for competing small responses.
The default retains smaller write chunks. Measure small-request p95/p99 and
memory use alongside bulk bytes per second when tuning either direction.

B<Using these settings:>

    my $server = PAGI::Server->new(
        app               => $app,
        read_buffer_size  => 65536,
        write_buffer_size => 8192,
    );

    # Try smaller reads for latency-sensitive mixed traffic.
    # Configure before starting workers or serving connections.
    $server->configure(read_buffer_size => 8192);

Both settings take positive integers in bytes; zero does not disable anything
and suffixes such as C<64k> are not accepted. Omitted or undefined constructor
values use defaults. In C<configure>, omitted fields remain unchanged and an
explicit C<undef> is invalid. A rejected field retains its previous value.

The settings apply to each new connection's underlying stream, including TLS,
HTTP, SSE, WebSocket and HTTP/2. HTTP/2 streams on one connection share the
same I/O settings. Set them during startup: configuration changes do not
retune open connections or already-forked workers.

These are I/O chunk lengths, not total buffer capacities, kernel socket buffer
sizes, request-body limits, or guaranteed PAGI event or WebSocket frame sizes.
Reads and writes may transfer fewer bytes. The stream does not wait to fill a
chunk before making progress, and a 64 KiB setting does not preallocate exactly
64 KiB per connection. Neither setting guarantees a streaming-message latency.

C<write_buffer_size> is independent of C<write_high_watermark> and
C<write_low_watermark>: the size controls a write chunk, while the watermarks
control backpressure on queued output. Changing a chunk size changes neither
the watermarks nor C<max_body_size>.

Bulk-transfer gains are workload dependent, not a guarantee that larger sizes
always win.

=item write_high_watermark => $bytes

B<Power user setting.> Maximum bytes to buffer in the socket write queue
before applying backpressure. When exceeded, C<< $send->() >> calls will
pause until the buffer drains below C<write_low_watermark>.
Default: 65536 (64KB).

This prevents unbounded memory growth when the server writes data faster
than the client can receive it. The default matches Python's asyncio
transport defaults, providing a good balance between throughput and
memory efficiency.

B<When to adjust:>

=over 4

=item * B<Increase> (e.g., 256KB-1MB) for high-throughput bulk transfers
where you want fewer context switches and higher throughput at the cost
of more per-connection memory.

=item * B<Decrease> (e.g., 16KB-32KB) if supporting many concurrent
connections where memory efficiency is critical.

=back

B<Example:>

    # High-throughput file server - larger buffers
    my $server = PAGI::Server->new(
        app                  => $app,
        write_high_watermark => 262144,  # 256KB
        write_low_watermark  => 65536,   # 64KB
    );

=item write_low_watermark => $bytes

B<Power user setting.> Threshold below which sending resumes after
backpressure was applied. Must be less than or equal to
C<write_high_watermark>. Default: 16384 (16KB, which is high/4).

A larger gap between high and low watermarks reduces oscillation
(frequent pause/resume cycles). A smaller gap provides more responsive
backpressure but may increase context switching.

B<Example:>

    # Minimize oscillation with wider gap
    my $server = PAGI::Server->new(
        app                  => $app,
        write_high_watermark => 131072,  # 128KB
        write_low_watermark  => 16384,   # 16KB (8:1 ratio)
    );

=item max_sends_per_turn => $count

How many sends that leave their scope open a worker runs before it returns
to the event loop for its other connections. The sends counted are
C<http.response.body> with C<more>, C<sse.send>, C<sse.comment> and
C<websocket.send>. A body send is counted whether or not its bytes go out:
a response to C<HEAD>, or with status 204 or 304, has no body on the wire,
but an application that streams one sends as often.

B<Default:> 384. C<0> turns it off.

Awaiting C<$send> gives the loop a chance to run only when the send has to
wait, and below C<write_high_watermark> it does not: a response streamed in
small sends runs until its buffer is full. Without a limit, many such
responses starting together hold every other connection on the worker for
a second or more. With it, once the worker has run that many such sends,
further ones are held: their Futures stay pending until the loop has
looked at its other connections. A scope's next four still go through, so
a short response is not held, and a request that never streams is not
held at all. The bytes of a held send are already on their way.

What it does not do: a response with more than four such sends takes turns
with the other streams, it is not served ahead of them; and the limit counts
sends, so an application that works for long between sends still holds the
loop for that long. The count starts again once it has been spent and the
loop has polled, not on every turn of the loop, so a worker with little to
do spends it now and then too: a scope that sends more than four times in
that turn has a send held until the next.

A held send is pending for a reason other than a slow client. Do not read
C<< $future->is_ready >> after a send as a backpressure signal; use
C<pagi.transport> for that.

Await every send, or keep its Future. A held send has written its bytes
before it waits, so one whose Future was dropped still delivers; but when
it resumes L<Future::AsyncAwait> warns that a suspended sub C<lost its
returning future>, as it does for any dropped send that had to wait.

B<When to adjust:> raise it when one worker serves many hundreds of
connections at once and throughput matters more than the wait: every
return to the loop costs more the more connections it watches. Lower it
for a shorter wait.

B<CLI:> C<--max-sends-per-turn 384>

=item max_body_size => $bytes

Maximum request body size in bytes. Default: 10,000,000 (10MB).
Set to 0 for unlimited (not recommended for public-facing servers).

Requests with Content-Length exceeding this limit receive HTTP 413
(Payload Too Large). Chunked requests are also checked as data arrives; for a
chunked body the limit counts the bytes received on the wire, chunk framing
and trailers included, not just the decoded content.

A body of undeclared length (chunked on HTTP/1.1, DATA without
C<content-length> on HTTP/2) can cross the limit after the application has
already started its response. A started response can never be replaced by a
second one, so no 413 is written. The scope ends with C<disconnect_reason>
C<body_too_large>. HTTP and SSE receives fail with C<pagi.disconnected> and
C<body_too_large> as the first detail. The server logs one line and truncates
the response on the wire (RST_STREAM on
HTTP/2, a close with no terminal framing on HTTP/1.1) so the client sees it as
incomplete. A streaming endpoint that accepts unknown-length uploads should
enforce its own per-route limit while reading, so it can report in band
instead:

    my $read = 0;
    while (1) {
        my $event = await $receive->();
        last if $event->{type} ne 'http.request';
        $read += length($event->{body} // '');
        if ($read > $MY_LIMIT) {
            await $send->({ type => 'http.response.body',
                            body => "upload too large\n", more => 1 });
            $scope->{'pagi.connection'}->abort;
            return;
        }
        last unless $event->{more};
    }

The limit also bounds a body the application never read at all. An
application that answers before reading (a 401, a 413 of its own) leaves the
rest of that body framed into an HTTP/1.1 connection, and the connection must
consume it before it can take another request (RFC 9112 section 9.3). That
discard stops at C<max_body_size>: within the limit the remainder is thrown
away and the connection serves the next request as usual; over it the
connection closes after the response, ending with C<body_too_large>. The scope
itself is untouched either way -- it ended cleanly with its response, so
C<on_complete> fired, C<disconnect_reason> is C<undef>, the client's response
is complete rather than truncated, and the close is logged at debug level
only.

B<Example:>

    my $server = PAGI::Server->new(
        app           => $app,
        max_body_size => 50_000_000,  # 50MB for file uploads
    );

    # Unlimited (use with caution)
    my $server = PAGI::Server->new(
        app           => $app,
        max_body_size => 0,
    );

B<CLI:> C<--max-body-size 50000000>

B<Security note:> Without a body size limit, attackers can exhaust server
memory with large requests. The 10MB default balances security with common
use cases (file uploads, JSON payloads). Increase for specific needs, or
use 0 only behind a reverse proxy that enforces its own limit.

=over 4

=item * A listening socket is created before forking

=item * Worker processes are spawned using C<< $loop->fork() >> which properly
handles IO::Async's C<$ONE_TRUE_LOOP> singleton

=item * Each worker gets a fresh event loop and runs lifespan startup independently

=item * Workers that exit are automatically respawned via C<< $loop->watch_process() >>

=item * Workers that fail lifespan startup (exit code 2) are B<not> respawned, since
the failure would just repeat. If B<every> worker fails startup so that no workers
remain, the master logs an error and exits non-zero, rather than holding the
listening socket with nothing serving -- so a process supervisor can restart it.

=item * SIGTERM/SIGINT triggers graceful shutdown of all workers

=back

=item max_header_size => $bytes

Maximum size in bytes of the request line and of the combined header block
for an HTTP/1.x request. Default: 8192 (8KB). A request line exceeding this
limit receives HTTP 414 (URI Too Long); a header block exceeding it receives
HTTP 431 (Request Header Fields Too Large). Both apply while the head is
still arriving, so a connection never buffers more than this for a head.
A head using bare LF line endings is refused with 400.

B<CLI:> C<--max-header-size 16384>

=item max_header_count => $count

Maximum number of header fields permitted in an HTTP/1.x request. Default:
100. Requests with more headers receive HTTP 431 (Request Header Fields Too
Large). This bounds memory and CPU spent parsing maliciously large header
sets.

B<CLI:> C<--max-header-count 200>

=item sync_file_threshold => $bytes

Threshold in bytes for synchronous file reads. Files smaller than this value
are read synchronously in the event loop; larger files use async I/O via
a worker pool.

B<Default:> 65536 (64KB)

Set to 0 for fully async file reads. This is recommended for:

=over 4

=item * Network filesystems (NFS, SMB, cloud storage)

=item * High-latency storage (spinning disks under load)

=item * Docker volumes with overlay filesystem

=back

The default (64KB) is optimized for local SSDs where small synchronous reads
are faster than the overhead of async I/O.

B<CLI:> C<--sync-file-threshold NUM>

=item max_requests => $count

Maximum number of requests a worker process will handle before restarting.
After serving this many requests, the worker gracefully shuts down and the
parent spawns a replacement.

B<Default:> 0 (disabled - workers run indefinitely)

B<When to use:>

=over 4

=item * Long-running deployments where gradual memory growth is a concern

=item * Applications with known memory leaks that can't be easily fixed

=item * Defense against slow memory growth (~6.5 bytes/request observed in PAGI)

=back

B<Note:> Only applies in multi-worker mode (C<< workers > 0 >>). In single-worker
mode, this setting is ignored.

B<CLI:> C<--max-requests 10000>

Example: With 4 workers and max_requests=10000, total capacity before any
restart is 40,000 requests. Workers restart individually without downtime.

=item timeout => $seconds

Connection idle timeout in seconds: how long an HTTP/1.x connection may wait
on the client. It runs from the moment the connection opens or a response
completes until the next request head has fully arrived, and bytes of an
unfinished head do not extend it, so a client trickling its headers cannot
hold the connection. While a request is handled it runs only when the
application is waiting for request body bytes the client has not sent yet,
and each body read restarts it; otherwise it is paused, so a handler may take
as long as it needs (see C<request_timeout> for stalled I/O). A receive the
application cancels while it waits (as C<< Future->wait_any >> cancels the
one that loses a race) stops waiting there and then. Over HTTP/2 it
is paused while any stream is open and starts over when the last one closes;
between streams, any read from the client counts as activity.
The internal disconnect reason recorded for this expiry follows
L<PAGI::Spec::Www/"Standard Disconnect Reasons">: C<idle_timeout> when no
request has ever completed on this connection (the client connected but
never sent one), C<keepalive_timeout> once a request has completed and the
kept-alive connection then idles out waiting for the next one.

B<Default:> 60

B<Performance note:> Each connection with a non-zero timeout reuses one
idle timer. When a deadline moves later the existing wakeup checks the
new deadline and reschedules only if needed. C<timeout =E<gt> 0> disables
the idle timer, including the deadline for incomplete HTTP/1.x request
heads. This can allow slow clients to hold connections indefinitely.

B<Example:>

    # Disable the idle timeout only in a controlled environment
    my $server = PAGI::Server->new(
        app     => $app,
        timeout => 0,
    );

    # Short timeout to reclaim connections quickly
    my $server = PAGI::Server->new(
        app     => $app,
        timeout => 30,
    );

B<CLI:> C<--timeout 0> or C<--timeout 30>

B<Note:> This differs from C<request_timeout> (stall timeout during active
request processing). C<timeout> also runs during HTTP/1.x
body waits as described above. For WebSocket and SSE, use
C<ws_idle_timeout> and C<sse_idle_timeout> respectively.

=item lifespan_startup_timeout => $seconds

Maximum time in seconds to wait for the lifespan application to signal startup
(by sending C<lifespan.startup.complete> or C<lifespan.startup.failed>). If the
lifespan handler neither signals startup nor returns within this window, the
server logs an error and aborts startup rather than blocking forever.

B<Default:> 30. C<< lifespan_startup_timeout => 0 >> is rejected at
construction and by C<configure()>: the PAGI Lifespan spec requires that a
server B<must not> block startup indefinitely waiting for a lifespan signal,
so there is no way to disable this bound.

=item lifespan_mode => 'auto' | 'on'

Controls how the server treats the lifespan protocol.

=over 4

=item * B<auto> (default) -- run the lifespan handler if the application has one.
If the application declines lifespan (by raising on the lifespan scope, or by
returning without signalling startup), the server continues without it. This is
the interoperable default: an application that does not implement lifespan still
runs.

=item * B<on> -- require lifespan. A decline at startup is B<fatal>: the server
logs it and refuses to start. Use this for applications whose startup must
succeed (for example, one that opens a database pool in lifespan).

=back

An explicit C<lifespan.startup.failed> aborts startup in all modes.

There is no C<off> mode: the PAGI Lifespan spec requires every server instance
or worker to send the lifespan events and forbids an "off" switch that skips
the protocol entirely ("Skipping the lifespan protocol entirely is not a
conforming option. ... A server must not offer an 'off' switch for this
protocol."). Passing C<< lifespan_mode => 'off' >> is rejected at construction.

B<Multi-worker mode:> each worker forked under C<workers> runs its own
lifespan handshake against its own copy of the application and inherits both
C<lifespan_mode> and C<lifespan_startup_timeout> from the master's
configuration -- a worker never silently falls back to the C<auto> default
when the master was configured with C<on>.

=item request_timeout => $seconds

Maximum time in seconds a request can stall without any I/O activity before
being terminated. This is a "stall timeout" - the timer restarts whenever data
is read from the client and whenever the application sends, not when the
client accepts bytes: an application that keeps sending keeps it from firing
for a client that has stopped reading. That case is C<write_timeout>'s.

B<Default:> 0 (disabled)

B<Why disabled by default:> Creating per-request timers adds overhead that
impacts throughput on high-performance workloads. For maximum performance,
this is disabled by default. Most production deployments run behind a reverse
proxy (nginx, haproxy) which provides its own timeout protection.

B<When to enable:>

=over 4

=item * Running PAGI directly without a reverse proxy

=item * Small/internal apps where simplicity matters more than max throughput

=item * Untrusted clients that might send data slowly or hang

=item * Defense against application bugs that cause requests to hang indefinitely

=back

B<How it works:>

=over 4

=item * Timer starts when request processing begins

=item * Timer resets on any read activity (receiving request body)

=item * Timer resets on each application send (C<$send>), whether or not the client takes the bytes

=item * If timer expires (no I/O for N seconds), connection is closed

=item * Not used for WebSocket/SSE (they have C<ws_idle_timeout>/C<sse_idle_timeout>)

=back

B<Example:>

    # Enable 30 second stall timeout (recommended when not behind proxy)
    my $server = PAGI::Server->new(
        app             => $app,
        request_timeout => 30,
    );

B<CLI:> C<--request-timeout 30>

B<Note:> This differs from C<timeout> (idle connection timeout). The
C<timeout> applies between requests on keep-alive connections. The
C<request_timeout> applies during active request processing.

=item write_timeout => $seconds

Disconnect a client that has stopped reading. While bytes are waiting to be
written to a connection, if the client takes none of them for this many
seconds, the connection is closed at once with the disconnect reason
C<write_timeout> (L<PAGI::Spec::Www>). Interrupted sends and HTTP and
SSE reads fail with C<pagi.disconnected>. A WebSocket receives
C<websocket.disconnect> with code C<1006> if no peer Close was received.

On HTTP/2 there are two clocks. The connection's is the one above: bytes
waiting in its write buffer that the client takes none of for this many
seconds close the connection. Each stream has its own as well: a stream with
bytes waiting in its queue that the connection takes none of for this many
seconds is reset (C<RST_STREAM> C<CANCEL>) and its application told
C<write_timeout>, while the connection and its other streams carry on. That
is a client that stopped reading one stream (flow control holds that stream's
bytes in its queue) while it still reads the others. The connection's buffer
is bounded by C<write_high_watermark> and its streams share it, so a stream's
bytes leave its queue only in its turn: a client reading many busy streams so
slowly that one of them goes this long without a turn loses that stream.

The clock runs only while bytes are queued, starts when they are, and every
write the client accepts restarts it -- so a client that reads slowly but
steadily is never cut off (on HTTP/2, while each of its streams gets a turn
within it), and a connection with nothing to send (an idle
keep-alive connection, a quiet SSE stream or WebSocket) is never timed out by
it. Progress over TCP comes in steps (the client's window reopens only once a
good part of it is free), so allow a slow client a few seconds. One timer per
server checks the connections, about once a second.

This is the timer for a client that stops reading: C<request_timeout>,
C<sse_idle_timeout> and C<ws_idle_timeout> restart on the application's sends,
so an application that keeps sending keeps them from firing.

B<Default:> 60. C<0> turns it off, which is how every PAGI::Server before
0.003000 behaved: a client that stopped reading held its connection, and the
application's queued output, for as long as it stayed connected.

B<CLI:> C<--write-timeout 60>

=item body_min_rate => $bytes_per_second

The average rate, in bytes per second, at which a client must send an HTTP/1.x
request body while the application is waiting for it. Only time the
application spends waiting for body bytes counts (a receive it cancels counts
until it is cancelled), and only once
C<body_rate_grace> seconds of it have passed; after that, each byte received
buys C<1/body_min_rate> more seconds, as Apache's C<mod_reqtimeout> C<MinRate>
does. A body arriving slower ends the request: a C<408 Request Timeout> if no
response has started, then the connection is closed (disconnect reason
C<client_timeout>). This stops a client from holding a connection by
trickling a body, which C<timeout> alone cannot (each body read restarts it).
C<0> turns the check off.

B<Default:> 500 (about 4 kbit/s)

B<CLI:> C<--body-min-rate 1000>

=item body_rate_grace => $seconds

Seconds of waiting for a request body before C<body_min_rate> applies.

B<Default:> 20

B<CLI:> C<--body-rate-grace 30>

=item ws_idle_timeout => $seconds

Maximum time in seconds a WebSocket connection can be idle without any
activity (no messages sent or received) before being closed.

B<Default:> 0 (disabled - WebSocket connections can be idle indefinitely)

When enabled, the timer resets on:

=over 4

=item * The application or server sending any WebSocket frame (accept, send, ping, close) -- when it is sent, not when the client takes it

=item * Receiving any WebSocket frame from client

=back

B<Example:>

    # Close idle WebSocket connections after 5 minutes
    my $server = PAGI::Server->new(
        app             => $app,
        ws_idle_timeout => 300,
    );

B<CLI:> C<--ws-idle-timeout 300>

B<Note:> For more sophisticated keep-alive behavior with ping/pong, use
C<< $ws->keepalive($interval, $timeout) >> for protocol-level ping/pong.

=item ws_close_timeout => $seconds

Maximum time in seconds the server waits for a WebSocket closing handshake to
complete after the application has initiated it with C<websocket.close>, before
ending the scope abnormally with the C<close_timeout> disconnect reason (close
code C<1006>).

A completed closing handshake requires the peer to answer the server's Close
with its own Close and the transport then to close. A peer that never answers
would otherwise leave the scope waiting forever; this option is the finite
bound on that wait that L<PAGI::Spec::Www> requires the server to enforce.

The same bound covers a closing handshake the peer starts. The server answers
the peer's Close at once, but the scope ends -- and the application receives
its C<websocket.disconnect> -- only when the transport then closes (HTTP/1.1)
or the client ends its stream (HTTP/2). A peer that never lets that happen is
ended C<close_incomplete> at this bound, with its own close code.

On HTTP/2, a C<server_error>, C<protocol_error> or C<queue_overflow> ends
the WebSocket scope immediately. The server gives the stream this many
seconds to finish, starting when it queues the Close. Time spent waiting
for flow-control credit counts. If the stream is still open, the server
resets only that stream with C<CANCEL>. The application keeps its original
disconnect reason.

B<Default:> 10

This bound is B<finite and positive>. Unlike C<ws_idle_timeout> and
C<sse_idle_timeout>, C<0> does not disable it -- the closing-handshake wait must
always be bounded -- so C<0>, a negative value, and a non-finite value (C<Inf>,
C<NaN>) are all rejected at construction.

Entering the closing phase cancels the scope's activity timers (the WebSocket
keepalive/pong timeout and the idle timeout) so that this deadline is the sole
bound governing the phase.

B<Example:>

    # Wait up to 30s for the peer to complete the closing handshake
    my $server = PAGI::Server->new(
        app              => $app,
        ws_close_timeout => 30,
    );

B<CLI:> A C<--ws-close-timeout> flag is a deliberate follow-up and is not yet
implemented; for now set this option through the constructor.

B<See also:> L<PAGI::Spec::Www/"Standard Disconnect Reasons"> for
C<close_timeout>, and its C<close_code>/C<close_reason> rules for C<1006>.

=item sse_idle_timeout => $seconds

Maximum time in seconds an SSE connection can be idle without any events
being sent before being closed.

B<Default:> 0 (disabled - SSE connections can be idle indefinitely)

The timer resets each time the application sends an event -- when it calls
C<$send>, not when the client takes it (including
comments and the initial headers).

B<Example:>

    # Close idle SSE connections after 2 minutes
    my $server = PAGI::Server->new(
        app              => $app,
        sse_idle_timeout => 120,
    );

B<CLI:> C<--sse-idle-timeout 120>

B<Note:> For SSE connections that may be legitimately idle, use
C<< $sse->keepalive($interval) >> to send periodic comment keepalives.

B<HTTP/2 caveat:> Over HTTP/2 this timeout applies at the connection level,
not per-stream. See L<PAGI::Server::Connection/SSE Idle Timeout over HTTP/2>
for details and recommendations.

=item heartbeat_timeout => $seconds

Worker liveness timeout in seconds. Only active in multi-worker mode
(C<< workers > 0 >>). Has no effect when running without workers
(C<< workers == 0 >>) — use C<timeout> for idle connection management there.

Each worker sends a heartbeat to the parent process via a Unix pipe at
an interval of C<heartbeat_timeout / 5>. The parent checks for missed
heartbeats every C<heartbeat_timeout / 2>. If a worker has not sent a
heartbeat within C<heartbeat_timeout> seconds, the parent kills it with
SIGKILL and respawns a replacement.

B<Which process consumes it:> both. The worker reads it to compute how
often it writes a heartbeat ping; the parent reads it to compute how
often it checks for missed heartbeats and how long to wait before
declaring a worker dead. Each worker process gets its own copy of this
value (propagated at spawn), so it always matches what the parent is
checking against.

B<What this detects:> Event loop starvation — when the worker's event
loop is completely blocked and cannot process any events. This happens
with blocking syscalls (C<sleep()>, synchronous DNS, blocking database
drivers), deadlocks, runaway CPU-bound computation, or any code that
does not yield to the event loop.

B<What this does NOT detect:> Slow async operations. A request handler
that does C<< await $db->query(...) >> for 5 minutes is fine — the
C<await> returns control to the event loop, so heartbeats continue
normally. This value should be larger than the maximum time you expect
any single operation to block the event loop without yielding.

B<Default:> 50 (seconds). Set to 0 to disable.

B<Example:>

    # Tighter heartbeat for latency-sensitive service
    my $server = PAGI::Server->new(
        app               => $app,
        workers           => 4,
        heartbeat_timeout => 20,
    );

    # Disable heartbeat monitoring
    my $server = PAGI::Server->new(
        app               => $app,
        workers           => 4,
        heartbeat_timeout => 0,
    );

B<CLI:> C<--heartbeat-timeout 20>

=item shutdown_timeout => $seconds

Maximum time in seconds to wait for graceful shutdown to complete.
Default: 30. On SIGTERM/SIGINT the server stops accepting new connections
and waits up to this many seconds for in-flight requests to finish before
forcing remaining connections closed. Within the same bound it then waits
for each connection's application to return -- the cleanup a
C<server_shutdown> disconnect starts, such as saving state -- before sending
C<lifespan.shutdown>; an application still running at the deadline is left,
with a warn line. C<lifespan.shutdown> then has up to this many seconds again
to complete.

In multi-worker mode the master sends each worker SIGTERM and escalates to
SIGKILL this many seconds later, so a worker's B<whole> shutdown -- finishing
requests, its applications returning, and C<lifespan.shutdown> -- must fit
within one C<shutdown_timeout>. A worker still busy then is killed, and its
C<lifespan.shutdown> does not complete. Keep application cleanup bounded,
return promptly after a C<server_shutdown> disconnect, and keep
C<lifespan.shutdown> short. A single-process server has no such limit.

B<CLI:> C<--shutdown-timeout 30>

=item validate_events => $bool

B<Deprecated, no-op.> Outbound event validation (shape and send sequencing,
per the PAGI spec) is always performed on every send path, in every
environment; there is no way to disable it. This option is accepted for
backward compatibility, is ignored, and will be removed in a future release.

=item loop_type => $backend

Specifies the IO::Async::Loop subclass to use when calling C<run()>.
This option is ignored when embedding the server in an existing loop.

B<Which process consumes it:> whichever process creates its own fresh
loop -- the single (or embedding) process calling C<run()>, and, in
multi-worker mode, each worker. Workers always build a brand-new loop
after forking (there is nothing to embed into post-fork), so
C<loop_type> applies there the same way it does under C<run()>, even
though the master's own loop may itself be an embedder-supplied one that
ignores this option.

B<Default:> Auto-detect (IO::Async chooses the best available backend)

B<Common values:>

    'EPoll'   - Linux epoll (recommended for Linux)
    'EV'      - libev-based (cross-platform, requires EV module)
    'Poll'    - POSIX poll() (portable fallback)
    'Select'  - select() (most portable, least scalable)

B<Example:>

    my $server = PAGI::Server->new(
        app       => $app,
        loop_type => 'EPoll',
    );
    $server->run;

B<CLI:> C<--loop EPoll> (via pagi-server)

B<Note:> The specified backend module must be installed. For example,
C<loop_type =E<gt> 'EPoll'> requires L<IO::Async::Loop::EPoll>.

=item h2_max_concurrent_streams => $count

B<(Experimental - HTTP/2 support may change in future releases.)>

Maximum number of concurrent HTTP/2 streams per connection. Each stream
represents an in-flight request/response exchange, bounding concurrent
resource consumption.

B<Note:> this does I<not> defend the HTTP/2 Rapid Reset attack
(CVE-2023-44487) — reset streams never count against this limit. Rapid Reset is
defended by the incoming-C<RST_STREAM> rate limit; see C<h2_rst_rate_limit>.

B<Default:> 100

This matches Apache httpd, H2O, and Hypercorn defaults. The RFC 7540 default
is unlimited, but 100 is the industry consensus for a safe maximum.

B<Tuning:> Increase for API gateways handling many small concurrent requests.
Decrease for memory-constrained environments or when each request is expensive.

=item h2_rst_rate_limit => { burst => 1000, rate => 33 }

B<(Experimental - HTTP/2.)> Token-bucket rate limit on incoming C<RST_STREAM>
frames, defending the HTTP/2 Rapid Reset attack (CVE-2023-44487). C<burst>
tokens are available immediately and refill at C<rate> per second; each
C<RST_STREAM> consumes one. When the bucket empties the server sends GOAWAY and
closes the connection. B<On by default> at nghttp2's defaults (burst 1000, rate
33), which only an abusive create-and-reset flood will hit. Raise the values to
loosen. Requires C<Net::HTTP2::nghttp2> >= 0.008 (nghttp2 >= 1.57).

=item h2_initial_window_size => $bytes

B<(Experimental)>

Initial HTTP/2 flow control window size per stream, in bytes. Controls how
much data a client can send before the server must acknowledge receipt. Also
affects how much response data the server can buffer per stream before the
client acknowledges.

B<Default:> 65535 (64KB minus 1, the RFC 7540 default)

B<Tuning:> Increase to 131072-262144 for high-throughput file upload/download
workloads where the default window causes flow control stalls on high-latency
connections. The tradeoff is higher per-stream memory usage.

=item h2_max_frame_size => $bytes

B<(Experimental)>

Maximum size of a single HTTP/2 frame payload, in bytes. Must be between
16384 (16KB, the RFC minimum) and 16777215 (16MB, the RFC maximum).

B<Default:> 16384 (16KB, the RFC 7540 default)

Most servers use the RFC default. Larger frames reduce framing overhead but
increase head-of-line blocking within a stream.

=item h2_enable_push => $bool

B<(Experimental)>

Enable HTTP/2 server push (SETTINGS_ENABLE_PUSH). When enabled, the server
can proactively push resources to the client before they are requested.

B<Default:> 0 (disabled)

Server push is effectively deprecated. Chrome removed support in 2022,
and nginx deprecated it in version 1.25.1. Unless you have a specific use
case requiring server push, leave this disabled.

=item h2_enable_connect_protocol => $bool

B<(Experimental)>

Enable the Extended CONNECT protocol (RFC 8441, SETTINGS_ENABLE_CONNECT_PROTOCOL).
Required for WebSocket-over-HTTP/2 tunneling.

B<Default:> 1 (enabled)

When enabled, clients can use the Extended CONNECT method with a C<:protocol>
pseudo-header to establish WebSocket connections over HTTP/2 streams. Disable
this only if you do not need WebSocket support over HTTP/2.

=item h2_max_header_list_size => $bytes

B<(Experimental)>

Maximum total size of the header block that the server will accept, in bytes.
This is the sum of all header name lengths, value lengths, and 32-byte per-entry
overhead as defined by RFC 7540 Section 6.5.2.

B<Default:> 65536 (64KB)

Matches Hypercorn and Node.js defaults. Provides a guard against header-based
memory exhaustion attacks while being generous enough for normal use including
large cookies and authorization tokens.

=back

=head1 METHODS

=head2 listen

    my $future = $server->listen;

Starts listening for connections. Returns a Future that completes when
the server is ready to accept connections.

=head2 shutdown

    my $future = $server->shutdown;

Initiates graceful shutdown. Returns a Future that completes when
shutdown is complete. When no other server on the same event loop is still
running, shutdown also stops the worker processes that read large files
(L<PAGI::Server::AsyncFile>), so none outlives the servers that used them.

=head2 port

    my $port = $server->port;

Returns the bound port number. Useful when port => 0 is used.

=head2 socket_path

    my $path = $server->socket_path;

Returns the Unix socket path of the first Unix socket listener,
or C<undef> if no Unix socket listeners are configured.

=head2 listeners

    my $listeners = $server->listeners;

Returns an arrayref of all normalized listener specifications.
Each entry is a hashref with C<type> (C<'tcp'> or C<'unix'>)
and type-specific keys (C<host>/C<port> for TCP, C<path> for Unix).

=head2 is_running

    my $bool = $server->is_running;

Returns true if the server is accepting connections.

=head2 connection_count

    my $count = $server->connection_count;

Returns the current number of active connections.

=head2 effective_max_connections

    my $max = $server->effective_max_connections;

Returns the effective maximum connections limit. If C<max_connections>
was set explicitly, returns that value. Otherwise returns the default
of 1000.

=head1 FILE RESPONSE STREAMING

PAGI::Server supports efficient file streaming via the C<file> and C<fh>
keys in C<http.response.body> events:

    # Stream entire file
    await $send->({
        type => 'http.response.body',
        file => '/path/to/file.mp4',
        more => 0,
    });

    # Stream partial file (for Range requests)
    await $send->({
        type => 'http.response.body',
        file => '/path/to/file.mp4',
        offset => 1000,
        length => 5000,
        more => 0,
    });

    # Stream from filehandle
    open my $fh, '<:raw', $file;
    await $send->({
        type => 'http.response.body',
        fh => $fh,
        length => $size,
        more => 0,
    });
    close $fh;

The server streams files in 64KB chunks to avoid memory bloat. Small files
(under 64KB) are read synchronously for speed; larger files use async I/O
via a worker pool (L<PAGI::Server::AsyncFile>, backed by
L<IO::Async::Function>) to avoid blocking the event loop. The pool is shared
by the servers on one event loop and stopped when the last of them shuts
down.

B<Deploy note:> a very large C<RLIMIT_NOFILE> (soft file-descriptor limit) on
the host -- around a million, the kind some container base images or systemd
units set by default -- makes each worker in this async-file-I/O pool take
over a second to start (measured: approximately 1.025s/worker at
C<nofile=1048576>). The cost is C<IO::Async::Internals::ChildManager>'s
post-fork file-descriptor-table sweep (it walks C<0 .. SC_OPEN_MAX>, the
path C<IO::Async::Function> uses to spawn a worker via C<spawn_child>); the
sweep's cost scales with the configured limit, not with how many descriptors
are actually open. This is specific to this worker pool: C<workers> worker
processes spawn via a bare C<fork> (no such sweep) and are unaffected
(measured: approximately 0.026s at the same C<nofile> setting). If large
files are served often enough that AsyncFile worker startup latency
matters, cap C<RLIMIT_NOFILE> to a realistic value for the deployment (a few
tens of thousands is enough for very high concurrency; see C<ulimit -n>
under L</System Tuning>) before starting the server.

=head2 Production Recommendations for Static Files

B<For production deployments, we strongly recommend delegating static file
serving to a reverse proxy:>

=over 4

=item 1. B<Use nginx, Apache, or a CDN>

Place a reverse proxy in front of PAGI::Server and let it handle static
files directly. This provides:

=over 4

=item * Optimized file serving with kernel sendfile

=item * Efficient caching and compression

=item * Protection from slow client attacks

=item * HTTP/2 and HTTP/3 support

=back

=item 2. B<Use L<PAGI::Middleware::XSendfile>>

For files that require authentication or authorization, use the XSendfile
middleware to delegate file serving to the reverse proxy:

    use PAGI::Middleware::Builder;

    my $app = builder {
        enable 'XSendfile',
            type    => 'X-Accel-Redirect',  # For Nginx
            mapping => { '/var/www/protected/' => '/internal/' };
        $my_app;
    };

See L<PAGI::Middleware::XSendfile> for details.

=back

=head1 ENABLING TLS SUPPORT

PAGI::Server supports HTTPS/TLS connections, but requires additional modules
that are not installed by default. This keeps the base installation minimal
for users who don't need TLS.

=head2 When You Need TLS

You need TLS if you want to:

=over 4

=item * Serve HTTPS traffic directly from PAGI::Server

=item * Test TLS locally during development

=item * Use client certificate authentication

=back

You B<don't> need TLS if you:

=over 4

=item * Use a reverse proxy (nginx, Apache) that handles TLS termination

=item * Only serve HTTP traffic on localhost for development

=item * Deploy behind a load balancer that provides TLS

=back

B<Production recommendation:> Use a reverse proxy (nginx, HAProxy, etc.) for
TLS termination. They offer better performance, easier certificate management,
and battle-tested security. PAGI::Server's TLS support is primarily for
development and testing.

=head2 Installing TLS Modules

To enable TLS support, install the required modules:

B<Using cpanm:>

    cpanm IO::Async::SSL IO::Socket::SSL

B<Using system packages (Debian/Ubuntu):>

    apt-get install libio-socket-ssl-perl

B<Using system packages (RHEL/CentOS):>

    yum install perl-IO-Socket-SSL

B<Verifying installation:>

    perl -MIO::Async::SSL -MIO::Socket::SSL -e 'print "TLS modules installed\n"'

=head2 Basic TLS Configuration

Once the modules are installed, configure TLS with certificate and key files:

    my $server = PAGI::Server->new(
        app  => $app,
        host => '0.0.0.0',
        port => 5000,
        ssl  => {
            cert_file => '/path/to/server.crt',
            key_file  => '/path/to/server.key',
        },
    );

=head2 Generating Self-Signed Certificates (Development)

For local development and testing, you can generate a self-signed certificate:

B<Quick self-signed certificate (1 year validity):>

    openssl req -x509 -newkey rsa:4096 -nodes \
        -keyout server.key -out server.crt -days 365 \
        -subj "/CN=localhost"

B<With Subject Alternative Names (recommended):>

    # Create config file
    cat > ssl.conf <<EOF
    [req]
    distinguished_name = req_distinguished_name
    x509_extensions = v3_req
    prompt = no

    [req_distinguished_name]
    CN = localhost

    [v3_req]
    subjectAltName = @alt_names

    [alt_names]
    DNS.1 = localhost
    DNS.2 = *.localhost
    IP.1 = 127.0.0.1
    EOF

    # Generate certificate
    openssl req -x509 -newkey rsa:4096 -nodes \
        -keyout server.key -out server.crt -days 365 \
        -config ssl.conf -extensions v3_req

B<Testing your TLS configuration:>

    # Start server
    pagi-server --app myapp.pl --ssl-cert server.crt --ssl-key server.key

    # Test with curl (ignore self-signed cert warning)
    curl -k https://localhost:5000/

B<Production certificates:>

For production, use certificates from a trusted CA (Let's Encrypt, etc.):

    # Let's Encrypt with certbot
    certbot certonly --standalone -d yourdomain.com

    # Then configure PAGI::Server
    my $server = PAGI::Server->new(
        app => $app,
        ssl => {
            cert_file => '/etc/letsencrypt/live/yourdomain.com/fullchain.pem',
            key_file  => '/etc/letsencrypt/live/yourdomain.com/privkey.pem',
        },
    );

=head2 Advanced TLS Configuration

See the C<ssl> option in L</CONSTRUCTOR> for details on:

=over 4

=item * Client certificate verification (C<verify_client>, C<ca_file>)

=item * TLS version requirements (C<min_version>)

=item * Custom cipher suites (C<cipher_list>)

=back

=head1 ENABLING HTTP/2 SUPPORT (EXPERIMENTAL)

B<HTTP/2 support is experimental.> The API and behavior may change in future
releases. Please report issues and provide feedback.

PAGI::Server provides native HTTP/2 support via the nghttp2 C library
(L<Net::HTTP2::nghttp2>). When enabled, the server supports both TLS-based
HTTP/2 (h2 via ALPN negotiation) and cleartext HTTP/2 (h2c).

=head2 Requirements

L<Net::HTTP2::nghttp2> must be installed, which requires the nghttp2 C library:

    # Install the C library
    brew install nghttp2          # macOS
    apt-get install libnghttp2-dev  # Debian/Ubuntu

    # Install the Perl bindings
    cpanm Net::HTTP2::nghttp2

=head2 Enabling HTTP/2

B<Via CLI (pagi-server):>

    # HTTP/2 over TLS (recommended for production)
    pagi-server --http2 --ssl-cert cert.pem --ssl-key key.pem --app myapp.pl

    # HTTP/2 cleartext (h2c, for development/testing)
    pagi-server --http2 --app myapp.pl

B<Via constructor:>

    my $server = PAGI::Server->new(
        app   => $app,
        http2 => 1,
        ssl   => { cert_file => 'cert.pem', key_file => 'key.pem' },
    );

=head2 How It Works

With TLS, the server advertises C<h2> and C<http/1.1> via ALPN during the
TLS handshake. Clients that support HTTP/2 will negotiate C<h2> automatically;
others fall back to HTTP/1.1 transparently.

Without TLS, the server detects HTTP/2 via the client connection preface
(h2c mode). HTTP/1.1 clients are handled normally.

=head2 HTTP/2 Features

=over 4

=item * Stream multiplexing (100 concurrent streams per connection by default)

=item * HPACK header compression

=item * Per-stream and connection-level flow control

=item * GOAWAY graceful session shutdown

=item * Stream state validation (RST_STREAM on protocol violations)

=item * WebSocket over HTTP/2 via Extended CONNECT (RFC 8441)

=back

=head2 Conformance

Tested against h2spec (the HTTP/2 conformance test suite): B<137/146 (93.8%)>.
All 9 remaining failures are shared with the bare nghttp2 C library and cannot
be fixed at the application level.

Load tested with h2load: 60,000 requests across 50 concurrent connections with
zero failures.

See L<PAGI::Server::Compliance> for full compliance details.

=head2 Configuration

HTTP/2 protocol settings are tuned via constructor options prefixed with
C<h2_>. See L</CONSTRUCTOR> for details on:

=over 4

=item * C<h2_max_concurrent_streams> - Max streams per connection (default: 100)

=item * C<h2_rst_rate_limit> - Incoming C<RST_STREAM> rate limit; HTTP/2 Rapid Reset defense (default burst 1000 / rate 33)

=item * C<h2_initial_window_size> - Flow control window (default: 65535)

=item * C<h2_max_frame_size> - Max frame payload (default: 16384)

=item * C<h2_enable_push> - Server push (default: disabled)

=item * C<h2_enable_connect_protocol> - WebSocket over HTTP/2 (default: enabled)

=item * C<h2_max_header_list_size> - Max header block size (default: 65536)

=back

=head1 SIGNAL HANDLING

PAGI::Server responds to Unix signals for process management. Signal behavior
differs between single-worker and multi-worker modes.

=head2 Supported Signals

=over 4

=item B<SIGTERM> - Graceful shutdown

Initiates graceful shutdown. The server stops accepting new connections,
waits for active requests to complete (up to C<shutdown_timeout> seconds),
then exits. Each open WebSocket is sent a Close with code C<1012> ("Service
Restart") first, on HTTP/1.1 and HTTP/2, and its application's
C<websocket.disconnect> reports C<1012> with reason C<server_shutdown>. The
server then waits, within C<shutdown_timeout>, for each connection's
application to return, so cleanup started by that disconnect can finish,
before C<lifespan.shutdown>. In multi-worker mode, SIGTERM is forwarded to all
workers.

    kill -TERM <pid>

=item B<SIGINT> - Graceful shutdown (Ctrl-C)

Same behavior as SIGTERM. Triggered by Ctrl-C in the terminal. In multi-worker
mode, the parent process catches SIGINT and coordinates shutdown of all workers
to ensure proper lifespan.shutdown handling.

    kill -INT <pid>
    # or press Ctrl-C in terminal

=item B<SIGHUP> - Graceful worker restart (multi-worker only)

Performs a zero-downtime worker restart by spawning new workers before
terminating old ones. Useful for recycling workers to reclaim leaked memory
or reset per-worker state without dropping active connections.

B<Note:> This does NOT reload application code. New workers fork from the
existing parent process and inherit the same loaded code. For code deploys,
perform a full server restart (SIGTERM + start).

    kill -HUP <pid>

In single-worker mode, SIGHUP is logged but ignored (no graceful restart
possible without multiple workers).

=item B<SIGTTIN> - Increase worker count (multi-worker only)

Spawns an additional worker process. Use this to scale up capacity dynamically.

    kill -TTIN <pid>

=item B<SIGTTOU> - Decrease worker count (multi-worker only)

Gracefully terminates one worker process. The minimum worker count is 1;
sending SIGTTOU when only one worker remains has no effect.

    kill -TTOU <pid>

=back

=head2 Signal Handling in Multi-Worker Mode

When running with C<< workers => N >> (where N > 1):

=over 4

=item * Parent process manages the worker pool

=item * Workers handle requests; parent handles signals

=item * SIGTERM/SIGINT to parent triggers coordinated shutdown of all workers

=item * Each worker runs lifespan.shutdown before exiting

=item * Workers that crash are automatically respawned

=item * Heartbeat monitoring detects workers with blocked event loops and replaces them automatically (see C<heartbeat_timeout>)

=back

=head2 Examples

B<Zero-downtime deployment:>

    # Deploy new code, then signal graceful restart
    kill -HUP $(cat /var/run/pagi.pid)

B<Scale workers based on load:>

    # Add workers during peak hours
    kill -TTIN $(cat /var/run/pagi.pid)
    kill -TTIN $(cat /var/run/pagi.pid)

    # Remove workers during quiet periods
    kill -TTOU $(cat /var/run/pagi.pid)

B<Graceful shutdown for maintenance:>

    # Stop accepting new connections, drain existing ones
    kill -TERM $(cat /var/run/pagi.pid)

=cut

# body_min_rate and body_rate_grace are finite numbers, zero or more.
sub _check_body_rate_options {
    my ($self) = @_;
    die "Invalid body_min_rate '$self->{body_min_rate}' - must be a non-negative number of bytes per second (0 turns it off)\n"
        unless _is_finite_non_negative($self->{body_min_rate});
    die "Invalid body_rate_grace '$self->{body_rate_grace}' - must be a non-negative number of seconds\n"
        unless _is_finite_non_negative($self->{body_rate_grace});
}

sub _is_finite_non_negative {
    my ($val) = @_;
    return defined($val) && !ref($val) && Scalar::Util::looks_like_number($val)
        && $val >= 0 && !POSIX::isinf($val) ? 1 : 0;
}

# True only for a finite, strictly positive number. Rejects 0, negatives,
# non-numbers, NaN (never > 0), and +/-Inf (isinf). Used to validate bounds that
# must always be finite, such as ws_close_timeout.
sub _is_finite_positive {
    my ($val) = @_;
    return 0 unless defined $val;
    return 0 unless Scalar::Util::looks_like_number($val);
    return 0 unless $val > 0;
    return 0 if POSIX::isinf($val);
    return 1;
}

sub _validate_io_buffer_size {
    my ($name, $value) = @_;
    die "Invalid $name - must be a positive integer number of bytes\n"
        unless defined($value) && !ref($value)
            && $value =~ /\A[0-9]+\z/ && $value > 0;
    return $value;
}

# max_sends_per_turn is a whole number of sends; 0 turns the limit off.
sub _validate_max_sends_per_turn {
    my ($count) = @_;
    die "Invalid max_sends_per_turn '" . ($count // 'undef') . "' - must be 0 (off) or a positive count\n"
        unless defined($count) && !ref($count) && $count =~ /\A(?:0|[1-9][0-9]*)\z/;
    return $count + 0;
}

sub _init {
    my ($self, $params) = @_;

    # Establish the log destination and threshold before anything else, so
    # a problem found while validating the remaining parameters can be
    # reported through the channel the caller configured.
    # Facts the runner knows and the server does not -- which application is
    # being served, which mode resolved and why. Rendered in the startup block
    # rather than printed separately, so startup reads as one thing.
    $self->{startup_notes}    = delete $params->{startup_notes} // [];
    # Called once when a master a hot restart started takes over from the
    # one that started it. The runner writes the pid file then rather than
    # at startup, so a new master that fails never touches the old one's.
    $self->{_on_takeover}     = delete $params->{_on_takeover};
    die "Invalid _on_takeover - must be a coderef\n"
        if defined $self->{_on_takeover} && ref($self->{_on_takeover}) ne 'CODE';
    $self->{logger}           = delete $params->{logger};
    die "Invalid logger - must be a coderef taking one hashref\n"
        if defined $self->{logger} && ref($self->{logger}) ne 'CODE';
    # The shape of every event and of the built-in sink. Fixed for the process
    # lifetime: the startup banner is emitted in it before configure can run.
    $self->{log_format} = delete $params->{log_format} // 'text';
    die "Invalid log_format '$self->{log_format}' - must be 'text' or 'json'\n"
        unless $self->{log_format} eq 'text' || $self->{log_format} eq 'json';
    die "log_format 'json' requires Cpanel::JSON::XS, which is not installed\n"
        if $self->{log_format} eq 'json' && !PAGI::Server::JSONLog::available();
    # quiet is a deprecated spelling of log_level => 'error'. An explicit
    # log_level wins: a threshold must not be overridden by a second control.
    my $quiet = delete $params->{quiet};
    $self->{log_level}        = delete $params->{log_level}
                             // ($quiet ? 'error' : 'info');
    # Validate log level
    my %valid_levels = (debug => 1, info => 2, warn => 3, error => 4);
    die "Invalid log_level '$self->{log_level}' - must be one of: debug, info, warn, error\n"
        unless $valid_levels{$self->{log_level}};
    $self->{_log_level_num}   = $valid_levels{$self->{log_level}};

    my $app = delete $params->{app};
    die "app is required" unless defined $app;
    $self->{app} = PAGI::Server::AppNormalizer::normalize_app($app, 'app');

    # Extract listener-related params
    my $listen      = delete $params->{listen};
    my $socket      = delete $params->{socket};
    my $socket_mode = delete $params->{socket_mode};
    my $host        = delete $params->{host};
    my $port        = delete $params->{port};
    $self->{ssl}    = delete $params->{ssl};
    $self->{disable_tls}      = delete $params->{disable_tls} // 0;  # Extract early for validation

    # Validate SSL certificate files at startup (fail fast)
    # Skip validation if TLS is explicitly disabled
    if (my $ssl = $self->{ssl}) {
        if ($self->{disable_tls}) {
            # Skip TLS setup and cert validation — ssl config is stored but not applied
            $self->_log(warn => "PAGI::Server: TLS disabled via disable_tls option, ssl config ignored");
        } else {
            if (my $cert = $ssl->{cert_file}) {
                die "SSL certificate file not found: $cert\n" unless -e $cert;
                die "SSL certificate file not readable: $cert\n" unless -r $cert;
            }
            if (my $key = $ssl->{key_file}) {
                die "SSL key file not found: $key\n" unless -e $key;
                die "SSL key file not readable: $key\n" unless -r $key;
            }
            if (my $ca = $ssl->{ca_file}) {
                die "SSL CA file not found: $ca\n" unless -e $ca;
                die "SSL CA file not readable: $ca\n" unless -r $ca;
            }
        }
    }

    # Normalize all listener forms to $self->{listeners}
    if ($listen) {
        # Explicit listen array
        die "Cannot specify both 'listen' and 'host' options\n" if defined $host;
        die "Cannot specify both 'listen' and 'port' options\n" if defined $port;
        die "Cannot specify both 'listen' and 'socket' options\n" if defined $socket;
        die "Cannot specify both 'listen' and 'socket_mode' options\n" if defined $socket_mode;
        die "'listen' must be a non-empty arrayref\n"
            unless ref $listen eq 'ARRAY' && @$listen;

        $self->{listeners} = [];
        for my $spec (@$listen) {
            die "Each listen spec must be a hashref\n" unless ref $spec eq 'HASH';
            if ($spec->{socket}) {
                die "Cannot specify both 'socket' and 'host' in a listen spec\n" if $spec->{host};
                die "Cannot specify both 'socket' and 'port' in a listen spec\n" if $spec->{port};
                push @{$self->{listeners}}, {
                    type        => 'unix',
                    path        => $spec->{socket},
                    socket_mode => $spec->{socket_mode},
                };
            } else {
                die "TCP listen spec requires both 'host' and 'port'\n"
                    unless defined $spec->{host} && defined $spec->{port};
                push @{$self->{listeners}}, {
                    type => 'tcp',
                    host => $spec->{host},
                    port => $spec->{port},
                };
            }
        }
        $self->{host} = undef;
        $self->{port} = undef;
    } elsif (defined $socket) {
        # Socket sugar
        die "Cannot specify both 'socket' and 'host' options\n" if defined $host;
        die "Cannot specify both 'socket' and 'port' options\n" if defined $port;
        $self->{listeners} = [{
            type        => 'unix',
            path        => $socket,
            socket_mode => $socket_mode,
        }];
        $self->{host} = undef;
        $self->{port} = undef;
    } else {
        # Host/port sugar (backward compatible default)
        $host //= '127.0.0.1';
        $port //= 5000;
        $self->{listeners} = [{
            type => 'tcp',
            host => $host,
            port => $port,
        }];
        $self->{host} = $host;
        $self->{port} = $port;
    }

    # Apply server-wide SSL to all TCP listeners
    if ($self->{ssl}) {
        for my $listener (@{$self->{listeners}}) {
            if ($listener->{type} eq 'tcp') {
                $listener->{ssl} = $self->{ssl};
            }
        }
    }

    $self->{extensions}       = delete $params->{extensions} // {};
    $self->{access_log}       = exists $params->{access_log} ? delete $params->{access_log} : \*STDERR;
    # JSON diagnostics mean a log pipeline is reading; give it JSON access
    # lines too unless a format was chosen.
    $self->{access_log_format} = delete $params->{access_log_format}
        // ($self->{log_format} eq 'json' ? 'json' : 'clf');
    $self->{_access_log_formatter} = $self->_compile_access_log_format(
        $self->{access_log_format}
    );
    $self->{timeout}          = delete $params->{timeout} // 60;  # Connection idle timeout (seconds)
    $self->{max_header_size}  = delete $params->{max_header_size} // 8192;  # Max header size in bytes
    $self->{max_header_count} = delete $params->{max_header_count} // 100;  # Max number of headers
    $self->{max_body_size}    = delete $params->{max_body_size} // 10_000_000;  # Max body size in bytes (10MB default, 0 = unlimited)
    $self->{workers}          = delete $params->{workers} // 0;   # Number of worker processes (0 = single process)
    $self->{max_requests}     = delete $params->{max_requests} // 0;  # 0 = unlimited
    $self->{listener_backlog} = delete $params->{listener_backlog} // 2048;   # Listener queue size
    $self->{shutdown_timeout}  = delete $params->{shutdown_timeout} // 30;  # Graceful shutdown timeout (seconds)
    $self->{reuseport}         = delete $params->{reuseport} // 0;  # SO_REUSEPORT mode for multi-worker
    $self->{max_receive_queue} = delete $params->{max_receive_queue} // 1000;  # Max WebSocket receive queue size (messages)
    $self->{max_disconnect_receives} = delete $params->{max_disconnect_receives} // 100;  # Receives answered with a synthesized disconnect event, per scope (0 = unlimited)
    die "Invalid max_disconnect_receives '$self->{max_disconnect_receives}' - must be 0 (unlimited) or a positive count\n"
        if $self->{max_disconnect_receives} < 0;
    $self->{max_ws_frame_size} = delete $params->{max_ws_frame_size} // 65536;  # Max WebSocket frame size in bytes (64KB default)
    $self->{max_connections}     = delete $params->{max_connections} // 0;  # 0 = use default (1000)
    $self->{sync_file_threshold} = delete $params->{sync_file_threshold} // 65536;  # Threshold for sync file reads (0=always async)
    $self->{request_timeout}     = delete $params->{request_timeout} // 0;  # Request stall timeout in seconds (0 = disabled, default for performance)
    $self->{body_min_rate}       = delete $params->{body_min_rate} // 500;   # Request body bytes/s while the app waits (0 = off)
    $self->{body_rate_grace}     = delete $params->{body_rate_grace} // 20;  # Seconds of waiting before body_min_rate applies
    _check_body_rate_options($self);
    $self->{ws_idle_timeout}     = delete $params->{ws_idle_timeout} // 0;   # WebSocket idle timeout (0 = disabled)
    $self->{sse_idle_timeout}    = delete $params->{sse_idle_timeout} // 0;  # SSE idle timeout (0 = disabled)
    $self->{write_timeout}       = delete $params->{write_timeout} // 60;    # Write-stall timeout (0 = disabled)
    die "write_timeout must be a number of seconds, 0 or more\n"
        unless $self->{write_timeout} =~ /\A[0-9]+(?:\.[0-9]+)?\z/;
    $self->{ws_close_timeout}    = delete $params->{ws_close_timeout} // 10;  # Bound on the WebSocket closing-handshake wait (finite, positive; no "zero disables")
    die "Invalid ws_close_timeout '$self->{ws_close_timeout}' - must be a finite, positive number of seconds; the WebSocket closing-handshake wait is always bounded (there is no 'zero disables')\n"
        unless _is_finite_positive($self->{ws_close_timeout});
    $self->{heartbeat_timeout}   = delete $params->{heartbeat_timeout} // 50;  # Worker heartbeat timeout (0 = disabled)
    $self->{lifespan_startup_timeout} = delete $params->{lifespan_startup_timeout} // 30;  # Max wait for lifespan startup signal
    die "Invalid lifespan_startup_timeout '0' - the PAGI Lifespan spec requires that a server must not block startup indefinitely waiting for a lifespan signal\n"
        if $self->{lifespan_startup_timeout} == 0;
    $self->{lifespan_mode}    = delete $params->{lifespan_mode} // 'auto';  # auto (default) | on (decline is fatal)
    die "Invalid lifespan_mode '$self->{lifespan_mode}' - must be 'auto' or 'on' ('off' is nonconforming: the PAGI Lifespan spec forbids skipping the protocol)\n"
        unless $self->{lifespan_mode} =~ /\A(?:auto|on)\z/;
    $self->{read_buffer_size} = _validate_io_buffer_size(
        'read_buffer_size', delete $params->{read_buffer_size} // 65536);
    $self->{write_buffer_size} = _validate_io_buffer_size(
        'write_buffer_size', delete $params->{write_buffer_size} // 8192);
    $self->{write_high_watermark} = delete $params->{write_high_watermark} // 65536;   # 64KB - pause sending above this
    $self->{write_low_watermark}  = delete $params->{write_low_watermark}  // 16384;   # 16KB - resume sending below this
    $self->{max_sends_per_turn} = _validate_max_sends_per_turn(delete $params->{max_sends_per_turn} // 384);  # 0 = off
    $self->{loop_type}           = delete $params->{loop_type};  # Optional loop backend (EPoll, EV, Poll, etc.)
    if (my $lt = $self->{loop_type}) {
        die "Invalid loop_type '$lt': must contain only letters, digits, and ::\n"
            unless $lt =~ /\A[A-Za-z][A-Za-z0-9_]*(?:::[A-Za-z][A-Za-z0-9_]*)*\z/;
    }
    # Deprecated: core event validation is mandatory; this flag is retained for compatibility and controls nothing.
    $self->{validate_events}     = delete $params->{validate_events}
        // (($ENV{PAGI_ENV} // '') eq 'development' ? 1 : 0);

    # HTTP/2 support (opt-in, experimental)
    $self->{http2} = delete $params->{http2} // 0;

    # HTTP/2 protocol settings (only used when http2 is enabled)
    my $h2_max_concurrent_streams  = delete $params->{h2_max_concurrent_streams}  // 100;
    my $h2_initial_window_size     = delete $params->{h2_initial_window_size}     // 65535;
    my $h2_max_frame_size          = delete $params->{h2_max_frame_size}          // 16384;
    my $h2_enable_push             = delete $params->{h2_enable_push}             // 0;
    my $h2_enable_connect_protocol = delete $params->{h2_enable_connect_protocol} // 1;
    my $h2_max_header_list_size    = delete $params->{h2_max_header_list_size}    // 65536;
    my $h2_rst_rate_limit = delete $params->{h2_rst_rate_limit} // { burst => 1000, rate => 33 };

    $self->{running}     = 0;
    $self->{bound_port}  = undef;
    $self->{listener}    = undef;
    $self->{connections} = {};  # Hash keyed by refaddr for O(1) add/remove
    $self->{protocol}    = PAGI::Server::Protocol::HTTP1->new(
        max_header_size  => $self->{max_header_size},
        max_header_count => $self->{max_header_count},
    );
    $self->{state}       = {};  # Shared state from lifespan
    $self->{worker_pids} = {};  # Track worker PIDs in multi-worker mode
    $self->{is_worker}   = 0;   # True if this is a worker process

    # Initialize HTTP/2 protocol handler if enabled and available
    if ($self->{http2}) {
        if ($HTTP2_AVAILABLE) {
            $self->{http2_protocol} = PAGI::Server::Protocol::HTTP2->new(
                max_concurrent_streams  => $h2_max_concurrent_streams,
                initial_window_size     => $h2_initial_window_size,
                max_frame_size          => $h2_max_frame_size,
                enable_push             => $h2_enable_push,
                enable_connect_protocol => $h2_enable_connect_protocol,
                max_header_list_size    => $h2_max_header_list_size,
                h2_rst_rate_limit       => $h2_rst_rate_limit,
            );
            $self->{http2_enabled} = 1;

            # h2c mode: HTTP/2 over cleartext (no TLS)
            if (!$self->{ssl}) {
                $self->{h2c_enabled} = 1;
            }
        } else {
            die <<"END_HTTP2_ERROR";
HTTP/2 support requested but Net::HTTP2::nghttp2 is not installed, or is
older than @{[ PAGI::Server::Protocol::HTTP2::MIN_NGHTTP2_VERSION() ]}.

To install:
    cpanm Net::HTTP2::nghttp2

Or disable HTTP/2:
    http2 => 0
END_HTTP2_ERROR
        }
    }

    $self->SUPER::_init($params);
}

sub configure {
    my ($self, %params) = @_;

    for my $name (qw(read_buffer_size write_buffer_size)) {
        if (exists $params{$name}) {
            $self->{$name} = _validate_io_buffer_size($name, delete $params{$name});
        }
    }

    if (exists $params{app}) {
        my $app = delete $params{app};
        $self->{app} = PAGI::Server::AppNormalizer::normalize_app($app, 'app');
    }
    if (exists $params{host}) {
        $self->{host} = delete $params{host};
    }
    if (exists $params{port}) {
        $self->{port} = delete $params{port};
    }
    if (exists $params{socket}) {
        delete $params{socket};
    }
    if (exists $params{socket_mode}) {
        delete $params{socket_mode};
    }
    if (exists $params{listen}) {
        delete $params{listen};
    }
    if (exists $params{ssl}) {
        $self->{ssl} = delete $params{ssl};
    }
    if (exists $params{extensions}) {
        $self->{extensions} = delete $params{extensions};
    }
    if (exists $params{access_log}) {
        $self->{access_log} = delete $params{access_log};
    }
    if (exists $params{access_log_format}) {
        $self->{access_log_format} = delete $params{access_log_format};
        $self->{_access_log_formatter} = $self->_compile_access_log_format(
            $self->{access_log_format}
        );
    }
    if (exists $params{logger}) {
        my $logger = delete $params{logger};
        die "Invalid logger - must be a coderef taking one hashref\n"
            if defined $logger && ref($logger) ne 'CODE';
        $self->{logger} = $logger;
    }
    if (exists $params{quiet}) {
        # Deprecated spelling of log_level => 'error'; ignored when log_level
        # is supplied in the same call, which is the control that wins.
        my $quiet = delete $params{quiet};
        if ($quiet && !exists $params{log_level}) {
            $params{log_level} = 'error';
        }
    }
    if (exists $params{log_level}) {
        my $level = delete $params{log_level};
        my %valid_levels = (debug => 1, info => 2, warn => 3, error => 4);
        die "Invalid log_level '$level' - must be one of: debug, info, warn, error\n"
            unless $valid_levels{$level};
        $self->{log_level} = $level;
        $self->{_log_level_num} = $valid_levels{$level};
    }
    if (exists $params{timeout}) {
        $self->{timeout} = delete $params{timeout};
    }
    if (exists $params{max_header_size}) {
        $self->{max_header_size} = delete $params{max_header_size};
    }
    if (exists $params{max_header_count}) {
        $self->{max_header_count} = delete $params{max_header_count};
    }
    if (exists $params{max_body_size}) {
        $self->{max_body_size} = delete $params{max_body_size};
    }
    if (exists $params{workers}) {
        $self->{workers} = delete $params{workers};
    }
    if (exists $params{max_requests}) {
        $self->{max_requests} = delete $params{max_requests};
    }
    if (exists $params{listener_backlog}) {
        $self->{listener_backlog} = delete $params{listener_backlog};
    }
    if (exists $params{shutdown_timeout}) {
        $self->{shutdown_timeout} = delete $params{shutdown_timeout};
    }
    if (exists $params{lifespan_startup_timeout}) {
        my $timeout = delete $params{lifespan_startup_timeout};
        die "Invalid lifespan_startup_timeout '0' - the PAGI Lifespan spec requires that a server must not block startup indefinitely waiting for a lifespan signal\n"
            if $timeout == 0;
        $self->{lifespan_startup_timeout} = $timeout;
    }
    if (exists $params{lifespan_mode}) {
        my $mode = delete $params{lifespan_mode};
        die "Invalid lifespan_mode '$mode' - must be 'auto' or 'on' ('off' is nonconforming: the PAGI Lifespan spec forbids skipping the protocol)\n"
            unless $mode =~ /\A(?:auto|on)\z/;
        $self->{lifespan_mode} = $mode;
    }
    if (exists $params{max_receive_queue}) {
        $self->{max_receive_queue} = delete $params{max_receive_queue};
    }
    if (exists $params{max_sends_per_turn}) {
        $self->{max_sends_per_turn} = _validate_max_sends_per_turn(delete $params{max_sends_per_turn});
    }
    if (exists $params{max_disconnect_receives}) {
        my $cap = delete $params{max_disconnect_receives};
        die "Invalid max_disconnect_receives '$cap' - must be 0 (unlimited) or a positive count\n"
            if $cap < 0;
        $self->{max_disconnect_receives} = $cap;
    }
    if (exists $params{max_ws_frame_size}) {
        $self->{max_ws_frame_size} = delete $params{max_ws_frame_size};
    }
    if (exists $params{max_connections}) {
        $self->{max_connections} = delete $params{max_connections};
    }
    if (exists $params{request_timeout}) {
        $self->{request_timeout} = delete $params{request_timeout};
    }
    if (exists $params{body_min_rate} || exists $params{body_rate_grace}) {
        $self->{body_min_rate}   = delete $params{body_min_rate}   if exists $params{body_min_rate};
        $self->{body_rate_grace} = delete $params{body_rate_grace} if exists $params{body_rate_grace};
        _check_body_rate_options($self);
    }
    if (exists $params{ws_idle_timeout}) {
        $self->{ws_idle_timeout} = delete $params{ws_idle_timeout};
    }
    if (exists $params{sse_idle_timeout}) {
        $self->{sse_idle_timeout} = delete $params{sse_idle_timeout};
    }
    if (exists $params{ws_close_timeout}) {
        my $t = delete $params{ws_close_timeout};
        die "Invalid ws_close_timeout '$t' - must be a finite, positive number of seconds; the WebSocket closing-handshake wait is always bounded (there is no 'zero disables')\n"
            unless _is_finite_positive($t);
        $self->{ws_close_timeout} = $t;
    }
    if (exists $params{http2}) {
        $self->{http2} = delete $params{http2};
    }

    $self->SUPER::configure(%params);
}

# Log levels: debug=1, info=2, warn=3, error=4, fatal=5.
# fatal is sortable but is not a valid log_level: a fatal threshold would
# silence errors. It exists so the five levels PSGI and Rack converged on can
# be handed to a sink unchanged.
my %_LOG_LEVELS = (debug => 1, info => 2, warn => 3, error => 4, fatal => 5);

# Emits exactly what the server emitted before the destination was replaceable.
my $_TEXT_SINK = sub { warn "$_[0]{message}\n" };

# One JSON object per line, through warn like the text sink, so --error-log and
# a $SIG{__WARN__} capture see it the same way.
my $_JSON_SINK = sub { warn PAGI::Server::JSONLog::diagnostic($_[0]) . "\n" };

sub _log {
    my ($self, $level, $msg, $category, $notes) = @_;

    my $level_num = $_LOG_LEVELS{$level} // 2;
    return if $level_num < $self->{_log_level_num};

    # The payload promises a message with no trailing newline, but most of
    # these interpolate $@ or $! from an ordinary die "...\n". Make the promise
    # true here rather than asking every sink author to chomp.
    $msg =~ s/\n+\z//;

    my $json = ($self->{log_format} // 'text') eq 'json';

    # Workers and the master share one destination, so a worker's messages say
    # which process they came from. In text that is a prefix (an unprefixed
    # line is the master's); in JSON it is the worker field instead.
    $msg = "Worker $self->{worker_num} ($$): $msg" if $self->{is_worker} && !$json;

    ($self->{logger} // ($json ? $_JSON_SINK : $_TEXT_SINK))->({
        level    => $level,
        message  => $msg,
        # Classes that log through the server name themselves, so a sink can
        # separate connection noise from lifecycle events.
        category => $category // 'PAGI::Server',
        pid      => $$,
        ($self->{is_worker} ? (worker => $self->{worker_num}) : ()),
        ($notes ? (notes => $notes) : ()),
    });
}

# A fact worth showing in the startup block rather than on a ragged line of its
# own. Workers never reach the banner -- it is emitted from _create_loop, which
# the worker path does not call -- so they report immediately instead, keeping
# their Worker N prefix.
sub _startup_note {
    my ($self, $label, $text) = @_;

    # The label carries the subject inside the block ("lifespan  not supported");
    # on its own line it has to be restored, or the message loses what it is about.
    return $self->_log(info => "$label $text") if $self->{is_worker};

    push @{ $self->{_startup_notes} ||= [] }, [$label, $text];
    return;
}

# The startup facts, once: what is running and where, then the notes in the
# order they are shown. Both banner shapes are built from this, so they cannot
# disagree.
sub _startup_banner_facts {
    my ($self, $where, $per_worker) = @_;

    my $identity = 'PAGI::Server ' . (__PACKAGE__->VERSION // 'unknown');

    my $loop_class = ref($self->loop);
    $loop_class =~ s/^IO::Async::Loop:://;  # Shorten for display

    my $max_conn = $self->effective_max_connections;
    $max_conn .= '/worker' if $per_worker;

    my @notes = (
        @{ $self->{startup_notes} || [] },      # contributed by the runner
        @{ $self->{_startup_notes} || [] },     # gathered during our own startup
        ['loop', sprintf('%s, max_conn %s, http2 %s, tls %s, future_xs %s',
            $loop_class,
            $max_conn,
            $self->_http2_status_string,
            $self->_tls_status_string,
            $self->_future_xs_status_string,
        )],
    );

    return ("$identity listening on $where", \@notes);
}

# The startup block as text lines: the headline, then every note, aligned. One
# builder for all four listen shapes, which is what stops them drifting apart.
sub _startup_banner {
    my ($self, $where, $per_worker) = @_;
    my ($headline, $notes) = $self->_startup_banner_facts($where, $per_worker);

    my $width = 0;
    for (@$notes) { $width = length $_->[0] if length $_->[0] > $width }

    return ($headline, map { sprintf('  %-*s  %s', $width, $_->[0], $_->[1]) } @$notes);
}

# Text shows the block line by line; JSON sends it as one event whose notes are
# fields, because a log pipeline reads records, not aligned columns.
sub _log_startup_banner {
    my ($self, $where, $per_worker) = @_;
    if (($self->{log_format} // 'text') eq 'json') {
        my ($headline, $notes) = $self->_startup_banner_facts($where, $per_worker);
        return $self->_log(info => $headline, undef, $notes);
    }
    $self->_log(info => $_) for $self->_startup_banner($where, $per_worker);
    return;
}

# Returns a human-readable TLS status string for the startup banner
sub _tls_status_string {
    my ($self) = @_;

    if ($self->{disable_tls}) {
        return $TLS_AVAILABLE ? 'disabled' : 'n/a (disabled)';
    }
    if ($self->{tls_enabled}) {
        return 'on';
    }
    return $TLS_AVAILABLE ? 'available' : 'not installed';
}

# Returns a human-readable HTTP/2 status string for the startup banner
sub _http2_status_string {
    my ($self) = @_;

    if ($self->{http2_enabled}) {
        return $self->{h2c_enabled} ? 'on (h2c)' : 'on';
    }
    return $HTTP2_AVAILABLE ? 'available' : 'not installed';
}

# Whether Future is actually XS-backed in this process: the fact, not the
# setting, since a Future compiled before PAGI::Server keeps its implementation.
sub _future_xs_in_use {
    return $INC{'Future.pm'} && Future->isa('Future::XS') ? 1 : 0;
}

# The startup block's word for it.
sub _future_xs_status_string {
    return $_[0]->_future_xs_in_use ? 'on' : 'off';
}

# Check if TLS modules are available
sub _check_tls_available {
    my ($self) = @_;

    # Allow forcing TLS off for testing — return false to skip TLS setup
    if ($self->{disable_tls}) {
        return 0;
    }

    return 1 if $TLS_AVAILABLE;

    die <<"END_TLS_ERROR";
TLS support requested but required modules not installed.

To enable HTTPS/TLS support, install:

    cpanm IO::Async::SSL IO::Socket::SSL

Or on Debian/Ubuntu:

    apt-get install libio-socket-ssl-perl

Then restart your application.
END_TLS_ERROR
}

# Build SSL configuration parameters for use by both single-worker and multi-worker modes.
# Returns a hashref of SSL params (including SSL_reuse_ctx) or undef if no SSL configured.
sub _build_ssl_config {
    my ($self) = @_;
    my $ssl = $self->{ssl} or return;

    return unless $self->_check_tls_available;

    my %ssl_params;
    $ssl_params{SSL_server}      = 1;
    $ssl_params{SSL_cert_file}   = $ssl->{cert_file} if $ssl->{cert_file};
    $ssl_params{SSL_key_file}    = $ssl->{key_file}  if $ssl->{key_file};
    # SSL_version as a true floor: negotiate the highest version the client also
    # supports at or above min_version, so TLS 1.3 is offered. IO::Socket::SSL
    # pins to an exact version for a bare 'TLSv1_2' (the trailing ':' does NOT
    # mean "or higher"), so instead start from auto-negotiation ('SSLv23') and
    # exclude every protocol below the floor. A min_version outside the
    # documented TLSv1_2/TLSv1_3 set is passed through unchanged.
    my @tls_order = qw(SSLv2 SSLv3 TLSv1 TLSv1_1 TLSv1_2 TLSv1_3);
    my $min_version = $ssl->{min_version} // 'TLSv1_2';
    if (grep { $_ eq $min_version } @tls_order) {
        my @below_floor;
        for my $v (@tls_order) {
            last if $v eq $min_version;
            push @below_floor, "!$v";
        }
        $ssl_params{SSL_version} = join(':', 'SSLv23', @below_floor);
    }
    else {
        $ssl_params{SSL_version} = $min_version;
    }
    $ssl_params{SSL_cipher_list} = $ssl->{cipher_list}
        // 'ECDHE+AESGCM:DHE+AESGCM:ECDHE+CHACHA20:!aNULL:!eNULL:!EXPORT:!DES:!RC4:!MD5:!PSK:!aECDH:!EDH-DSS-DES-CBC3-SHA:!KRB5-DES-CBC3-SHA';

    if ($ssl->{verify_client}) {
        # SSL_VERIFY_PEER (0x01) | SSL_VERIFY_FAIL_IF_NO_PEER_CERT (0x02)
        $ssl_params{SSL_verify_mode} = 0x03;
        $ssl_params{SSL_ca_file} = $ssl->{ca_file} if $ssl->{ca_file};
    } else {
        $ssl_params{SSL_verify_mode} = 0x00;  # SSL_VERIFY_NONE
    }

    # ALPN negotiation for HTTP/2 support
    if ($self->{http2} && $HTTP2_AVAILABLE) {
        $ssl_params{SSL_alpn_protocols} = ['h2', 'http/1.1'];
        $self->{http2_enabled} = 1;
        $self->{h2c_enabled} = 0;  # TLS mode, not cleartext
    }

    # Pre-create shared SSL context to avoid per-connection CA bundle parsing
    my $ssl_ctx = IO::Socket::SSL::SSL_Context->new(\%ssl_params);
    $self->{_ssl_ctx} = $ssl_ctx;
    $ssl_params{SSL_reuse_ctx} = $ssl_ctx;

    # Mark TLS enabled and auto-add tls extension
    $self->{tls_enabled} = 1;
    $self->{extensions}{tls} = {} unless exists $self->{extensions}{tls};

    return \%ssl_params;
}

=head2 run

    $server->run;

Standalone entry point that creates an event loop, starts the server,
and runs until shutdown. This is the simplest way to run a PAGI server:

    my $server = PAGI::Server->new(
        app  => $app,
        port => 8080,
    );
    $server->run;

For embedding in an existing IO::Async application, use the traditional
pattern instead:

    my $loop = IO::Async::Loop->new;
    $loop->add($server);
    $server->listen->get;
    $loop->run;

The C<run()> method handles:

=over 4

=item * Creating the event loop (respecting C<loop_type> if set)

=item * Adding the server to the loop

=item * Starting the listener

=item * Setting up signal handlers for graceful shutdown

=item * Running the event loop until shutdown

=back

=cut

sub run {
    my ($self) = @_;

    my $loop = $self->_create_loop;
    $loop->add($self);

    # Start listening with error handling
    eval { $self->listen->get };
    if ($@) {
        my $error = $@;
        my $port = $self->{port};
        if ($error =~ /Address already in use/i) {
            die "Error: Port $port is already in use\n";
        }
        elsif ($error =~ /Permission denied/i) {
            die "Error: Permission denied to bind to port $port\n";
        }
        die "Error starting server: $error\n";
    }

    # Run the event loop (signal handlers were set up by listen())
    $loop->run;

    # If the loop stopped because every worker failed to start (multi-worker),
    # exit non-zero so a process supervisor restarts us rather than seeing a
    # clean exit from a server that never served anything.
    if ($self->{_workers_failed}) {
        die "All workers failed to start; no workers remain\n";
    }
}

# Create an event loop, respecting loop_type config
sub _create_loop {
    my ($self) = @_;

    if (my $loop_type = $self->{loop_type}) {
        die "Invalid loop_type '$loop_type': must contain only letters, digits, and ::\n"
            unless $loop_type =~ /\A[A-Za-z][A-Za-z0-9_]*(?:::[A-Za-z][A-Za-z0-9_]*)*\z/;
        my $loop_class = "IO::Async::Loop::$loop_type";
        (my $loop_file = "$loop_class.pm") =~ s{::}{/}g;
        eval { require $loop_file }
            or die "Cannot load loop backend '$loop_type': $@\n" .
                   "Install it with: cpanm $loop_class\n";
        return $loop_class->new;
    }

    require IO::Async::Loop;
    return IO::Async::Loop->new;
}

# Listener fds this process's live PAGI::Server instances have published in
# PAGI_REUSE. The env var is ambient process state meant for the exec-based
# hot-restart handoff; without this registry, a SECOND server constructed in
# the same process would collect a sibling's live listener as "inherited"
# and reap it as unmatched -- closing it out from under both the sibling and
# the event loop (IO::Async::Loop::Epoll croaks on the ensuing fd reuse).
# Across exec the interpreter restarts and the registry is empty, so real
# hot-restart inheritance is unaffected; forked workers inherit the copy and
# correctly leave the master's fds alone.
my %OWNED_REUSE_FDS;

# Lists a listening socket in PAGI_REUSE, where a master a hot restart starts
# finds it, and in %OWNED_REUSE_FDS, so another server in this process
# leaves it alone. $port is the bound port (TCP).
sub _publish_for_hot_restart {
    my ($spec, $fd, $port) = @_;
    my $reuse_key = $spec->{type} eq 'unix'
        ? "unix:$spec->{path}:$fd"
        : "$spec->{host}:$port:$fd";
    $spec->{_reuse_key} = $reuse_key;
    $spec->{_reuse_fd}  = $fd;
    $OWNED_REUSE_FDS{$fd} = 1;
    $ENV{PAGI_REUSE} = length($ENV{PAGI_REUSE} // '')
        ? "$ENV{PAGI_REUSE},$reuse_key"
        : $reuse_key;
}

async sub listen {
    my ($self) = @_;

    return if $self->{running};

    # Multi-worker mode uses a completely different code path
    if ($self->{workers} && $self->{workers} > 0) {
        return $self->_listen_multiworker;
    }

    # A failed listen will never run shutdown. The lifespan task may
    # still be awaiting startup work or its next receive after a bind error.
    my $listen = $self->_listen_singleworker;
    $listen->on_fail(sub { $self->_cancel_lifespan_app });
    return await $listen;
}

# Single-worker mode - uses IO::Async normally
async sub _listen_singleworker {
    my ($self) = @_;

    weaken(my $weak_self = $self);

    # Run lifespan startup before accepting connections
    my $startup_result = await $self->_run_lifespan_startup;

    if (!$startup_result->{success}) {
        my $message = $startup_result->{message} // 'Lifespan startup failed';
        $self->_log(error => "PAGI Server startup failed: $message");
        die "Lifespan startup failed: $message\n";
    }

    # Collect any inherited fds (from PAGI_REUSE or LISTEN_FDS)
    my $inherited = $self->_collect_inherited_fds;

    # Iterate over listeners array, creating one IO::Async::Listener per spec
    my @listen_entries;
    for my $spec (@{$self->{listeners}}) {

        # Check for inherited fd matching this spec
        my $match_key = $spec->{type} eq 'unix'
            ? "unix:$spec->{path}"
            : "$spec->{host}:$spec->{port}";

        if (my $inh = delete $inherited->{$match_key}) {
            # Reuse inherited fd — skip bind/listen entirely
            $spec->{_inherited} = 1;

            my $handle = $inh->{handle};
            if (!$handle) {
                my $class = $inh->{type} eq 'unix'
                    ? 'IO::Socket::UNIX' : 'IO::Socket::INET';
                require IO::Socket::UNIX if $inh->{type} eq 'unix';
                $handle = $class->new_from_fd($inh->{fd}, 'r')
                    or die "Cannot open inherited fd $inh->{fd}: $!\n";
            }

            if ($inh->{type} eq 'tcp' && $handle->can('sockport')) {
                $spec->{port} = $handle->sockport;
                $self->{bound_port} //= $spec->{port};
            }

            my $spec_ref = $spec;
            weaken(my $weak_inner = $self);
            # Preserve the existing TLS path for inherited listeners.
            my $listener_class = ($inh->{type} eq 'unix' || !$self->{ssl})
                ? 'PAGI::Server::Listener' : 'IO::Async::Listener';
            my $listener = $listener_class->new(
                handle    => $handle,
                on_stream => sub {
                    my ($l, $stream) = @_;
                    return unless $weak_inner;
                    $weak_inner->_on_connection($stream, $spec_ref);
                },
            );
            $self->add_child($listener);

            $self->_log(info => "Reusing inherited fd $inh->{fd} for $match_key"
                . " (source: $inh->{source})");

            # LISTEN_FDS is gone from the environment now: a master a hot
            # restart starts finds a socket systemd handed over only here.
            _publish_for_hot_restart($spec, $inh->{fd}, $spec->{port})
                if $inh->{source} eq 'systemd';

            push @listen_entries, { listener => $listener, spec => $spec };
            next;  # Skip normal bind/listen
        }

        my $spec_copy = $spec;  # capture for closure
        # The SSL listen extension owns its acceptor; only cleartext listeners
        # can use our batching acceptor. Build the SSL context just once.
        my $ssl_params = $spec->{type} eq 'tcp' ? $self->_build_ssl_config : undef;
        my $listener_class = $ssl_params ? 'IO::Async::Listener' : 'PAGI::Server::Listener';
        my $listener = $listener_class->new(
            on_stream => sub {
                my ($listener, $stream) = @_;
                return unless $weak_self;
                $weak_self->_on_connection($stream, $spec_copy);
            },
        );

        $self->add_child($listener);

        # Build listener options
        my %listen_opts = (
            queuesize => $self->{listener_backlog},
        );

        if ($spec->{type} eq 'unix') {
            # Remove stale socket file if it exists
            unlink $spec->{path} if -e $spec->{path};

            $listen_opts{addr} = {
                family   => 'unix',
                socktype => 'stream',
                path     => $spec->{path},
            };

            if ($self->{tls_enabled}) {
                $self->_log(info => "Note: TLS is configured but does not apply to Unix socket $spec->{path}");
            }
        } else {
            # TCP listener
            $listen_opts{addr} = {
                family   => 'inet',
                socktype => 'stream',
                ip       => $spec->{host},
                port     => $spec->{port},
            };

            # Add SSL options if configured (TCP only)
            if ($ssl_params) {
                $listen_opts{extensions} = ['SSL'];
                %listen_opts = (%listen_opts, %$ssl_params);

                $listen_opts{on_ssl_error} = sub {
                    return unless $weak_self;
                    $weak_self->_log(debug => "SSL handshake failed: $_[0]");
                };
            }
        }

        # Set restrictive umask for Unix socket bind to prevent brief
        # permission window (CVE-2023-45145 pattern in Redis)
        my $old_umask;
        if ($spec->{type} eq 'unix') {
            $old_umask = umask(0177);  # Owner-only until chmod
        }

        await $listener->listen(%listen_opts);

        # Restore umask after bind
        umask($old_umask) if defined $old_umask;

        # Configure accept error handler after listen() to avoid SSL extension conflicts
        eval {
            $listener->configure(
                on_accept_error => sub {
                    my ($listener, $error) = @_;
                    return unless $weak_self;
                    $weak_self->_on_accept_error($error);
                },
            );
        };
        if ($@) {
            $self->_log(debug => "Could not configure on_accept_error (likely SSL listener): $@");
        }

        # Post-listen setup
        if ($spec->{type} eq 'unix') {
            # Apply socket permissions if configured
            if (defined $spec->{socket_mode}) {
                chmod $spec->{socket_mode}, $spec->{path};
            }
        } else {
            # Store the actual bound port from the listener's read handle
            my $socket = $listener->read_handle;
            if ($socket && $socket->can('sockport')) {
                my $bound = $socket->sockport;
                $spec->{port} = $bound;  # update spec with actual port
                $self->{bound_port} //= $bound;  # first TCP port wins
            }
        }

        # Register in PAGI_REUSE for hot restart fd inheritance
        my $rh = $listener->read_handle;
        if ($rh) {
            my $fd = fileno($rh);
            _publish_for_hot_restart($spec, $fd, $spec->{port}) if defined $fd;
        }

        push @listen_entries, { listener => $listener, spec => $spec };
    }

    # Warn about unmatched inherited fds
    for my $key (sort keys %$inherited) {
        my $inh = $inherited->{$key};
        $self->_log(warn => "Inherited fd $inh->{fd} ($key) does not match "
            . "any listener spec — closing");
        if ($inh->{handle}) {
            close($inh->{handle});
        } else {
            POSIX::close($inh->{fd});
        }
    }

    $self->{_listen_entries} = \@listen_entries;
    # Backward compat: keep $self->{listener} pointing to first entry
    $self->{listener} = $listen_entries[0]{listener} if @listen_entries;
    $self->{running} = 1;

    # Set up signal handlers for graceful shutdown (single-worker mode)
    # Note: Windows doesn't support Unix signals, so this is skipped there
    unless (WIN32) {
        my $shutdown_triggered = 0;
        my $shutdown_handler = sub {
            my ($signal) = @_;
            my $self = $weak_self or return;
            return if $shutdown_triggered;
            $shutdown_triggered = 1;
            # Say so. A graceful stop that prints nothing is indistinguishable
            # from the process being killed, which is the one thing an operator
            # watching a terminal wants to be able to tell apart.
            $self->_log(info => "Received $signal, shutting down");
            $self->adopt_future(
                $self->shutdown->on_done(sub {
                    $self->_log(info => 'Shutdown complete');
                    $self->loop->stop;
                })->on_fail(sub {
                    my ($error) = @_;
                    $self->_log(error => "Shutdown error: $error");
                    $self->loop->stop;  # Still stop even on error
                })
            );
        };
        $self->loop->watch_signal(TERM => sub { $shutdown_handler->('TERM') });
        $self->loop->watch_signal(INT  => sub { $shutdown_handler->('INT')  });

        # HUP in single-worker mode just warns (graceful restart requires multi-worker)
        $self->loop->watch_signal(HUP => sub {
            $weak_self->_log(warn => "Received HUP signal (graceful restart only works in multi-worker mode)")
                if $weak_self;
        });

        $self->loop->watch_signal(USR2 => sub {
            $weak_self->_log(warn => "Received USR2 signal (hot restart only works in multi-worker mode)")
                if $weak_self;
        });
    }

    # Warn if access_log is a terminal (slow for benchmarks)
    if ($self->{access_log} && -t $self->{access_log}) {
        $self->_startup_note(note =>
            'access_log is a terminal; use a file when benchmarking');
    }

    # Log listening banner
    my $scheme = $self->{tls_enabled} ? 'https' : 'http';
    my @addrs;
    for my $entry (@listen_entries) {
        my $s = $entry->{spec};
        push @addrs, $s->{type} eq 'unix'
            ? "unix:$s->{path}"
            : "$scheme://$s->{host}:$s->{port}/";
    }
    $self->_log_startup_banner(join(', ', @addrs));

    # Warn in production if using default max_connections
    if (($ENV{PAGI_ENV} // '') eq 'production' && !$self->{max_connections}) {
        $self->_log(warn =>
            "Using default max_connections (1000). For production, consider tuning this value " .
            "based on your workload. See 'perldoc PAGI::Server' for guidance."
        );
    }

    return $self;
}

# Multi-worker mode - forks workers, each with their own event loop
sub _listen_multiworker {
    my ($self) = @_;

    my $workers = $self->{workers};
    my $reuseport = $self->{reuseport};

    # Create all listening sockets before forking workers
    my @listen_entries;

    # Collect any inherited fds (from PAGI_REUSE or LISTEN_FDS)
    my $inherited = $self->_collect_inherited_fds;

    for my $spec (@{$self->{listeners}}) {
        my $socket;

        # Check for inherited fd matching this spec
        my $match_key = $spec->{type} eq 'unix'
            ? "unix:$spec->{path}"
            : "$spec->{host}:$spec->{port}";

        if (my $inh = delete $inherited->{$match_key}) {
            $spec->{_inherited} = 1;

            if ($inh->{handle}) {
                $socket = $inh->{handle};
            } else {
                my $class = $inh->{type} eq 'unix'
                    ? 'IO::Socket::UNIX' : 'IO::Socket::INET';
                require IO::Socket::UNIX if $inh->{type} eq 'unix';
                $socket = $class->new_from_fd($inh->{fd}, 'r')
                    or die "Cannot open inherited fd $inh->{fd}: $!\n";
            }

            if ($inh->{type} eq 'tcp' && $socket->can('sockport')) {
                $spec->{bound_port} = $socket->sockport;
                $self->{bound_port} //= $spec->{bound_port};
            }

            $self->_log(info => "Reusing inherited fd $inh->{fd} for $match_key"
                . " (source: $inh->{source})");

            # LISTEN_FDS is gone from the environment now: a master a hot
            # restart starts finds a socket systemd handed over only here.
            _publish_for_hot_restart($spec, $inh->{fd}, $spec->{port})
                if $inh->{source} eq 'systemd';
        }
        elsif ($spec->{type} eq 'unix') {
            # Unix socket: parent creates, workers inherit
            unlink $spec->{path} if -e $spec->{path};

            # Set restrictive umask for bind (CVE-2023-45145 mitigation)
            my $old_umask = umask(0177);

            require IO::Socket::UNIX;
            $socket = IO::Socket::UNIX->new(
                Local   => $spec->{path},
                Type    => Socket::SOCK_STREAM(),
                Listen  => $self->{listener_backlog},
            ) or die "Cannot create Unix socket $spec->{path}: $!";

            umask($old_umask);

            if (defined $spec->{socket_mode}) {
                chmod($spec->{socket_mode}, $spec->{path})
                    or die "Cannot chmod $spec->{path}: $!\n";
            }

            # Register in PAGI_REUSE for hot restart fd inheritance
            _publish_for_hot_restart($spec, fileno($socket))
                if $socket && !$spec->{_inherited};
        } elsif ($reuseport) {
            # reuseport TCP: probe to get port, workers create their own
            # Note: reuseport sockets are not registered in PAGI_REUSE because
            # each worker creates its own socket. fd inheritance for reuseport
            # mode is not currently supported — use shared-socket mode for
            # hot restart / systemd socket activation.
            my $probe_socket = IO::Socket::INET->new(
                LocalAddr => $spec->{host},
                LocalPort => $spec->{port},
                Proto     => 'tcp',
                Listen    => 1,
                ReuseAddr => 1,
                ReusePort => 1,
            ) or die "Cannot bind to $spec->{host}:$spec->{port}: $!";
            $spec->{bound_port} = $probe_socket->sockport;
            $self->{bound_port} //= $spec->{bound_port};
            close($probe_socket);
        } else {
            # Shared-socket TCP: parent creates, workers inherit
            $socket = IO::Socket::INET->new(
                LocalAddr => $spec->{host},
                LocalPort => $spec->{port},
                Proto     => 'tcp',
                Listen    => $self->{listener_backlog},
                ReuseAddr => 1,
                Blocking  => 0,
            ) or die "Cannot create listening socket on $spec->{host}:$spec->{port}: $!";
            $spec->{bound_port} = $socket->sockport;
            $self->{bound_port} //= $spec->{bound_port};

            # Register in PAGI_REUSE for hot restart fd inheritance
            _publish_for_hot_restart($spec, fileno($socket), $socket->sockport)
                if $socket && !$spec->{_inherited};
        }

        push @listen_entries, { socket => $socket, spec => $spec };
    }

    # Warn about unmatched inherited fds
    for my $key (sort keys %$inherited) {
        my $inh = $inherited->{$key};
        $self->_log(warn => "Inherited fd $inh->{fd} ($key) does not match "
            . "any listener spec — closing");
        if ($inh->{handle}) {
            close($inh->{handle});
        } else {
            POSIX::close($inh->{fd});
        }
    }

    $self->{_listen_entries} = \@listen_entries;
    # Backward compat: keep listen_socket pointing to first entry's socket
    $self->{listen_socket} = $listen_entries[0]{socket} if @listen_entries && $listen_entries[0]{socket};

    $self->{running} = 1;

    # Validate TLS modules and set tls_enabled before forking workers
    if ($self->{ssl}) {
        $self->_check_tls_available;
        $self->{tls_enabled} = 1;
    }

    my $scheme = $self->{ssl} ? 'https' : 'http';
    my $mode = $reuseport ? 'reuseport' : 'shared-socket';

    # Warn if access_log is a terminal (slow for benchmarks)
    if ($self->{access_log} && -t $self->{access_log}) {
        $self->_startup_note(note =>
            'access_log is a terminal; use a file when benchmarking');
    }

    # Log listening banner for all listeners
    my @addrs;
    for my $entry (@listen_entries) {
        my $s = $entry->{spec};
        if ($s->{type} eq 'unix') {
            push @addrs, "unix:$s->{path}";
        } else {
            my $port = $s->{bound_port} // $s->{port};
            push @addrs, "$scheme://$s->{host}:$port/";
        }
    }
    my $where = join(', ', @addrs) . " with $workers workers ($mode)";
    $self->_log_startup_banner($where, 'per worker');

    # Warn in production if using default max_connections
    if (($ENV{PAGI_ENV} // '') eq 'production' && !$self->{max_connections}) {
        $self->_log(warn =>
            "Using default max_connections (1000). For production, consider tuning this value " .
            "based on your workload. See 'perldoc PAGI::Server' for guidance."
        );
    }

    my $loop = $self->loop;

    # Fork the workers FIRST, before setting up signal handlers.
    # This prevents children from inheriting the parent's sigpipe setup,
    # which can cause issues with Ctrl-C signal delivery on macOS.
    for my $i (1 .. $workers) {
        $self->_spawn_worker(\@listen_entries, $i);
    }

    # Set up signal handlers for parent process AFTER forking
    # Note: Windows doesn't support Unix signals, so this is skipped there
    unless (WIN32) {
        $loop->watch_signal(TERM => sub { $self->_initiate_multiworker_shutdown('TERM') });
        $loop->watch_signal(INT  => sub { $self->_initiate_multiworker_shutdown('INT')  });
        $loop->watch_signal(HUP => sub { $self->_graceful_restart });
        $loop->watch_signal(TTIN => sub { $self->_increase_workers });
        $loop->watch_signal(TTOU => sub { $self->_decrease_workers });
        $loop->watch_signal(USR2 => sub { $self->_hot_restart });
    }

    # Start heartbeat monitor if enabled
    if ($self->{heartbeat_timeout} && $self->{heartbeat_timeout} > 0) {
        my $hb_timeout = $self->{heartbeat_timeout};
        my $check_interval = $hb_timeout / 2;
        weaken(my $weak_self = $self);

        my $hb_check_timer = IO::Async::Timer::Periodic->new(
            interval => $check_interval,
            on_tick  => sub {
                return unless $weak_self;
                return if $weak_self->{shutting_down};

                my $now = time();
                for my $pid (keys %{$weak_self->{worker_pids}}) {
                    my $info = $weak_self->{worker_pids}{$pid};
                    next unless $info->{heartbeat_rd};

                    # Drain all available heartbeat bytes
                    while (sysread($info->{heartbeat_rd}, my $buf, 64)) {
                        $info->{last_heartbeat} = $now;
                    }

                    # Kill if heartbeat expired
                    if ($now - $info->{last_heartbeat} > $hb_timeout) {
                        $weak_self->_log(warn =>
                            "Worker $pid (worker $info->{worker_num}) heartbeat " .
                            "timeout after ${hb_timeout}s, sending SIGKILL");
                        kill 'KILL', $pid;
                    }
                }
            },
        );

        $self->add_child($hb_check_timer);
        $hb_check_timer->start;
        $self->{_heartbeat_check_timer} = $hb_check_timer;
    }

    # Hot restart handoff: if we were spawned by USR2, signal the old master
    if (my $old_master_pid = delete $ENV{PAGI_MASTER_PID}) {
        $old_master_pid = int($old_master_pid);

        # Wait for workers to be healthy before retiring old master
        # Delay = half the heartbeat timeout + 1 second buffer
        my $handoff_delay = ($self->{heartbeat_timeout} || 10) / 2 + 1;
        weaken(my $weak_self_handoff = $self);

        $self->loop->watch_time(
            after => $handoff_delay,
            code  => sub {
                return unless $weak_self_handoff;

                my $worker_count = scalar keys %{$weak_self_handoff->{worker_pids}};
                if ($worker_count == 0) {
                    $weak_self_handoff->_log(error =>
                        "Hot restart: no workers running, not retiring old master $old_master_pid");
                    return;
                }

                # This master is in charge from here. The pid file names it
                # before the old master is told to stop, so the old one's
                # exit finds it isn't its own and leaves it.
                $weak_self_handoff->{_on_takeover}->() if $weak_self_handoff->{_on_takeover};

                if (kill(0, $old_master_pid)) {
                    $weak_self_handoff->_log(info =>
                        "Hot restart: $worker_count workers healthy, "
                        . "sending SIGTERM to old master $old_master_pid");
                    kill('TERM', $old_master_pid);
                } else {
                    $weak_self_handoff->_log(warn =>
                        "Hot restart: old master $old_master_pid is no longer running");
                }
            },
        );
    }

    # Return immediately - caller (Runner) will call $loop->run()
    # This is consistent with single-worker mode behavior
    return $self;
}

# Collect inherited file descriptors from PAGI_REUSE and LISTEN_FDS.
# Returns a hashref keyed by "host:port" or "unix:path", values are
# { fd, type, host/port/path, handle?, source }
sub _collect_inherited_fds {
    my ($self) = @_;
    my %inherited;

    # Source 1: PAGI_REUSE (format: addr:port:fd,unix:path:fd,...)
    if (my $reuse = $ENV{PAGI_REUSE}) {
        for my $entry (split /,/, $reuse) {
            if ($entry =~ /^unix:(.+):(\d+)$/) {
                my ($path, $fd) = ($1, int($2));
                $inherited{"unix:$path"} = {
                    fd => $fd, type => 'unix', path => $path,
                    source => 'pagi_reuse',
                };
            } elsif ($entry =~ /^(\[.+?\]):(\d+):(\d+)$/) {
                my ($host, $port, $fd) = ($1, int($2), int($3));
                $inherited{"$host:$port"} = {
                    fd => $fd, type => 'tcp', host => $host, port => $port,
                    source => 'pagi_reuse',
                };
            } elsif ($entry =~ /^(.+):(\d+):(\d+)$/) {
                my ($host, $port, $fd) = ($1, int($2), int($3));
                $inherited{"$host:$port"} = {
                    fd => $fd, type => 'tcp', host => $host, port => $port,
                    source => 'pagi_reuse',
                };
            }
            # Malformed entries silently skipped
        }
    }

    # Source 2: LISTEN_FDS (systemd socket activation)
    my $listen_fds = $ENV{LISTEN_FDS};
    if (defined $listen_fds && $listen_fds =~ /^\d+$/ && $listen_fds > 0) {
        if (defined $ENV{LISTEN_PID} && $ENV{LISTEN_PID} == $$) {
            my $n = int($listen_fds);
            for my $i (0 .. $n - 1) {
                my $fd = 3 + $i;  # SD_LISTEN_FDS_START

                my $fh;
                unless (open($fh, '+<&=', $fd)) {
                    $self->_log(warn => "Cannot fdopen inherited fd $fd: $!");
                    next;
                }

                my $addr = getsockname($fh);
                unless ($addr) {
                    $self->_log(warn => "Cannot getsockname on inherited fd $fd: $!");
                    next;
                }

                my $family = sockaddr_family($addr);

                if ($family == AF_UNIX) {
                    my $path = unpack_sockaddr_un($addr);
                    my $key = "unix:$path";
                    $inherited{$key} //= {
                        fd => $fd, type => 'unix', path => $path,
                        handle => $fh, source => 'systemd',
                    };
                } elsif ($family == AF_INET) {
                    my ($port, $host_packed) = unpack_sockaddr_in($addr);
                    my $host = Socket::inet_ntoa($host_packed);
                    my $key = "$host:$port";
                    $inherited{$key} //= {
                        fd => $fd, type => 'tcp', host => $host, port => $port,
                        handle => $fh, source => 'systemd',
                    };
                } else {
                    $self->_log(warn =>
                        "Inherited fd $fd has unsupported address family $family");
                }
            }
        }

        # Always clean up systemd env vars (per sd_listen_fds spec)
        delete @ENV{qw(LISTEN_FDS LISTEN_PID LISTEN_FDNAMES)};
    }

    # Entries published by a live sibling server in THIS process are not
    # inheritance -- leave them alone (neither claim nor close).
    for my $key (keys %inherited) {
        next unless $OWNED_REUSE_FDS{ $inherited{$key}{fd} };
        $self->_log(debug => "PAGI_REUSE entry $key belongs to a live server "
            . "in this process; leaving it alone");
        delete $inherited{$key};
    }

    return \%inherited;
}

# Initiate graceful shutdown in multi-worker mode
sub _initiate_multiworker_shutdown {
    my ($self, $signal) = @_;

    return if $self->{shutting_down};
    $self->{shutting_down} = 1;
    $self->{running} = 0;

    # See the single-worker handler: a silent graceful stop cannot be told
    # apart from the process being killed.
    $self->_log(info => "Received $signal, shutting down $self->{workers} workers")
        if defined $signal;

    # Stop heartbeat monitoring — shutdown escalation timer handles stuck workers
    if ($self->{_heartbeat_check_timer}) {
        $self->{_heartbeat_check_timer}->stop;
        $self->remove_child($self->{_heartbeat_check_timer});
        delete $self->{_heartbeat_check_timer};
    }

    # Close all listen sockets to stop accepting new connections
    # (skip during hot restart — new master is using these fds)
    if (!$self->{_hot_restart_in_progress}) {
        for my $entry (@{$self->{_listen_entries} // []}) {
            if ($entry->{socket}) {
                close($entry->{socket});
            }
        }
        if ($self->{listen_socket}) {
            delete $self->{listen_socket};
        }
    }

    # Clean up PAGI_REUSE entries (skip during hot restart)
    if (!$self->{_hot_restart_in_progress}) {
        for my $entry (@{$self->{_listen_entries} // []}) {
            my $key = $entry->{spec}{_reuse_key};
            if ($key && defined $ENV{PAGI_REUSE}) {
                $ENV{PAGI_REUSE} =~ s/(?:^|,)\Q$key\E//;
                delete $OWNED_REUSE_FDS{ $entry->{spec}{_reuse_fd} }
                    if defined $entry->{spec}{_reuse_fd};
                $ENV{PAGI_REUSE} =~ s/^,// if defined $ENV{PAGI_REUSE};
            }
        }
    }

    # Clean up Unix socket files (skip inherited, skip during hot restart)
    if (!$self->{_hot_restart_in_progress}) {
        for my $entry (@{$self->{_listen_entries} // []}) {
            if ($entry->{spec}{type} eq 'unix'
                && !$entry->{spec}{_inherited}
                && -e $entry->{spec}{path}) {
                unlink $entry->{spec}{path};
            }
        }
    }

    # Signal all workers to shutdown
    for my $pid (keys %{$self->{worker_pids}}) {
        kill 'TERM', $pid;
    }

    # If no workers, stop the loop immediately
    if (!keys %{$self->{worker_pids}}) {
        $self->loop->stop;
        return;
    }

    # Escalate to SIGKILL after shutdown_timeout for workers that ignore SIGTERM
    my $timeout = $self->{shutdown_timeout} // 30;
    weaken(my $weak_self = $self);
    $self->{_shutdown_kill_timer} = $self->loop->watch_time(
        after => $timeout,
        code  => sub {
            return unless $weak_self;
            for my $pid (keys %{$weak_self->{worker_pids}}) {
                $weak_self->_log(warn =>
                    "Worker $pid did not exit after ${timeout}s, sending SIGKILL");
                kill 'KILL', $pid;
            }
        },
    );
}

# Graceful restart: replace all workers one by one
sub _graceful_restart {
    my ($self) = @_;

    return if $self->{shutting_down};

    $self->_log(info => "Received HUP, performing graceful restart");

    # Signal all current workers to shutdown
    # watch_process callbacks will respawn them
    my $timeout = $self->{shutdown_timeout} // 30;
    for my $pid (keys %{$self->{worker_pids}}) {
        kill 'TERM', $pid;

        # Escalate to SIGKILL if worker doesn't exit within shutdown_timeout
        weaken(my $weak_self = $self);
        $self->{_restart_kill_timers}{$pid} = $self->loop->watch_time(
            after => $timeout,
            code  => sub {
                return unless $weak_self;
                if (exists $weak_self->{worker_pids}{$pid}) {
                    $weak_self->_log(warn =>
                        "Worker $pid did not exit after ${timeout}s during restart, sending SIGKILL");
                    kill 'KILL', $pid;
                }
            },
        );
    }
}

# Hot restart: fork+exec a new master that inherits listen sockets via PAGI_REUSE
sub _hot_restart {
    my ($self) = @_;

    if ($self->{_hot_restart_in_progress}) {
        $self->_log(warn => "Hot restart already in progress, ignoring USR2");
        return;
    }

    if ($self->{shutting_down}) {
        $self->_log(warn => "Server is shutting down, ignoring USR2");
        return;
    }

    $self->{_hot_restart_in_progress} = 1;
    $self->_log(info => "Received USR2, starting hot restart");

    # Store our PID so the new master can signal us when ready
    $ENV{PAGI_MASTER_PID} = $$;

    # Fork and exec a new master process
    my $pid = fork();

    if (!defined $pid) {
        $self->_log(error => "Hot restart fork failed: $!");
        $self->{_hot_restart_in_progress} = 0;
        delete $ENV{PAGI_MASTER_PID};
        return;
    }

    if ($pid == 0) {
        # Child: exec new master. Listening sockets are close-on-exec, so a
        # process the application starts doesn't hold them (Perl sets that
        # on sockets it creates or adopts). The new master must inherit
        # them, so clear it on exactly these, here, just before exec.
        for my $entry (@{$self->{_listen_entries} // []}) {
            my $socket = $entry->{socket} or next;
            my $flags = fcntl($socket, Fcntl::F_GETFD(), 0) // next;
            fcntl($socket, Fcntl::F_SETFD(), $flags & ~Fcntl::FD_CLOEXEC());
        }
        my @args = defined $ENV{PAGI_ARGV}
            ? split(/\0/, $ENV{PAGI_ARGV})
            : ();
        exec($^X, $0, @args)
            or do {
                $self->_log(error => "Hot restart exec failed: $!");
                POSIX::_exit(1);
            };
    }

    # Parent: keep serving, and watch the new master. If it exits before it
    # has taken over (it tells this master to stop first), the hot restart
    # failed: say so, and accept the next USR2.
    weaken(my $weak_self = $self);
    $self->loop->watch_process($pid => sub {
        my ($exit_pid, $exitcode) = @_;
        return unless $weak_self && !$weak_self->{shutting_down};
        $weak_self->{_hot_restart_in_progress} = 0;
        my $how = POSIX::WIFSIGNALED($exitcode)
            ? 'was killed by signal ' . POSIX::WTERMSIG($exitcode)
            : 'exited with status ' . POSIX::WEXITSTATUS($exitcode);
        $weak_self->_log(error => "Hot restart failed: new master $exit_pid $how before taking over; "
            . "still serving, and the next USR2 tries again");
    });
    $self->_log(info => "Hot restart: new master spawned as PID $pid");
}

# Increase worker pool by 1
sub _increase_workers {
    my ($self) = @_;

    return if $self->{shutting_down};

    my $current = scalar keys %{$self->{worker_pids}};
    my $new_worker_num = $current + 1;

    $self->_log(info => "Received TTIN, spawning worker $new_worker_num (total: $new_worker_num)");
    $self->_spawn_worker($self->{_listen_entries}, $new_worker_num);
}

# Decrease worker pool by 1
sub _decrease_workers {
    my ($self) = @_;

    return if $self->{shutting_down};

    my @pids = keys %{$self->{worker_pids}};
    return unless @pids > 1;  # Keep at least 1 worker

    my $victim_pid = $pids[-1];  # Kill most recent
    my $remaining = scalar(@pids) - 1;

    $self->_log(info => "Received TTOU, killing worker (remaining: $remaining)");

    # Mark as "don't respawn" by setting a flag before killing
    $self->{_dont_respawn}{$victim_pid} = 1;
    kill 'TERM', $victim_pid;
}

sub _spawn_worker {
    my ($self, $listen_entries, $worker_num) = @_;

    my $loop = $self->loop;
    weaken(my $weak_self = $self);

    # Create heartbeat pipe if enabled
    my ($hb_rd, $hb_wr);
    if ($self->{heartbeat_timeout} && $self->{heartbeat_timeout} > 0) {
        pipe($hb_rd, $hb_wr) or die "Cannot create heartbeat pipe: $!";
    }

    # Set IGNORE before fork - child inherits it. IO::Async only resets
    # CODE refs, so 'IGNORE' (a string) survives. Child must NOT call
    # watch_signal(INT) or it will overwrite the IGNORE.
    my $old_sigint = $SIG{INT};
    $SIG{INT} = 'IGNORE' unless WIN32;

    my $pid = $loop->fork(
        code => sub {
            close($hb_rd) if $hb_rd;
            $self->_run_as_worker($listen_entries, $worker_num, $hb_wr);
            return 0;
        },
    );

    # Restore parent's SIGINT handler
    $SIG{INT} = $old_sigint unless WIN32;

    die "Fork failed" unless defined $pid;

    # Parent — close write end, set read end non-blocking
    if ($hb_wr) {
        close($hb_wr);
        $hb_rd->blocking(0);
    }

    # Parent - track the worker
    $self->{worker_pids}{$pid} = {
        worker_num     => $worker_num,
        started        => time(),
        heartbeat_rd   => $hb_rd,
        last_heartbeat => time(),
    };

    # Use watch_process to handle worker exit (replaces manual SIGCHLD handling)
    $loop->watch_process($pid => sub {
        my ($exit_pid, $exitcode) = @_;
        return unless $weak_self;

        # Close heartbeat pipe read end
        if (my $info = $weak_self->{worker_pids}{$exit_pid}) {
            close($info->{heartbeat_rd}) if $info->{heartbeat_rd};
        }

        # Remove from tracking
        delete $weak_self->{worker_pids}{$exit_pid};

        # Cancel per-worker restart kill timer if one exists
        if (my $timer_id = delete $weak_self->{_restart_kill_timers}{$exit_pid}) {
            $loop->unwatch_time($timer_id);
        }

        # Check exit code: exit(2) = startup failure, don't respawn
        my $exit_code = $exitcode >> 8;
        if ($exit_code == 2) {
            $weak_self->_log(warn => "Worker $worker_num startup failed, not respawning");
            # Don't respawn - startup failure would just repeat
        }
        # Respawn if still running and not shutting down
        elsif ($weak_self->{running} && !$weak_self->{shutting_down}) {
            # Don't respawn if this was a TTOU reduction
            unless (delete $weak_self->{_dont_respawn}{$exit_pid}) {
                $weak_self->_spawn_worker($listen_entries, $worker_num);
            }
        }

        # Check if all workers have exited.
        if (!keys %{$weak_self->{worker_pids}}) {
            if ($weak_self->{shutting_down}) {
                # Normal shutdown: stop once the last worker is gone.
                if ($weak_self->{_shutdown_kill_timer}) {
                    $loop->unwatch_time($weak_self->{_shutdown_kill_timer});
                    delete $weak_self->{_shutdown_kill_timer};
                }
                $loop->stop;
            }
            else {
                # Not shutting down, yet no workers remain and none were
                # respawned -- e.g. every worker failed lifespan startup (exit 2).
                # The master would otherwise sit holding the listening socket with
                # zero workers serving and never exit. Like uvicorn (#1115/#1177),
                # stop and exit non-zero so a supervisor detects the failure and
                # restarts us.
                $weak_self->_log(error =>
                    "All workers have exited and none were respawned; shutting down");
                $weak_self->{_workers_failed} = 1;
                $loop->stop;
            }
        }
    });

    return $pid;
}

sub _run_as_worker {
    my ($self, $listen_entries, $worker_num, $heartbeat_wr) = @_;

    # Note: $SIG{INT} = 'IGNORE' inherited from parent - do NOT call watch_signal(INT)
    #       or it will overwrite the IGNORE with a CODE ref!
    #
    # The loop itself is created below, after $worker_server exists, via
    # $worker_server->_create_loop -- so it respects a configured loop_type
    # the same way the single-process run() path does. (Note: $ONE_TRUE_LOOP
    # was already cleared by $loop->fork(), so this always creates a fresh loop.)

    # In reuseport mode, each worker creates its own TCP listening socket
    my $reuseport = $self->{reuseport};
    for my $entry (@$listen_entries) {
        my $spec = $entry->{spec};
        if (!$entry->{socket} && $reuseport && $spec->{type} eq 'tcp') {
            $entry->{socket} = IO::Socket::INET->new(
                LocalAddr => $spec->{host},
                LocalPort => $spec->{bound_port},
                Proto     => 'tcp',
                Listen    => $self->{listener_backlog},
                ReuseAddr => 1,
                ReusePort => 1,
                Blocking  => 0,
            ) or die "Worker $worker_num: Cannot create listening socket: $!";
        }
    }

    # Build listener specs for the worker server constructor
    my @listen_specs;
    for my $entry (@$listen_entries) {
        my $s = $entry->{spec};
        if ($s->{type} eq 'unix') {
            push @listen_specs, { socket => $s->{path}, (defined $s->{socket_mode} ? (socket_mode => $s->{socket_mode}) : ()) };
        } else {
            push @listen_specs, { host => $s->{host}, port => $s->{port}, ($s->{ssl} ? (ssl => $s->{ssl}) : ()) };
        }
    }

    # Create a fresh server instance for this worker (single-worker mode)
    my $worker_server = PAGI::Server->new(
        app             => $self->{app},
        listen          => \@listen_specs,
        ssl             => $self->{ssl},
        http2           => $self->{http2},
        extensions      => $self->{extensions},
        access_log      => $self->{access_log},
        log_level       => $self->{log_level},
        logger            => $self->{logger},             # a coderef survives fork
        access_log_format => $self->{access_log_format},
        log_format        => $self->{log_format},
        timeout         => $self->{timeout},
        max_header_size  => $self->{max_header_size},
        max_header_count => $self->{max_header_count},
        max_body_size    => $self->{max_body_size},
        max_requests     => $self->{max_requests},
        shutdown_timeout    => $self->{shutdown_timeout},
        request_timeout     => $self->{request_timeout},
        body_min_rate       => $self->{body_min_rate},
        body_rate_grace     => $self->{body_rate_grace},
        ws_idle_timeout     => $self->{ws_idle_timeout},
        sse_idle_timeout    => $self->{sse_idle_timeout},
        write_timeout       => $self->{write_timeout},
        ws_close_timeout    => $self->{ws_close_timeout},
        sync_file_threshold => $self->{sync_file_threshold},
        max_receive_queue   => $self->{max_receive_queue},
        max_disconnect_receives => $self->{max_disconnect_receives},
        max_ws_frame_size   => $self->{max_ws_frame_size},
        read_buffer_size  => $self->{read_buffer_size},
        write_buffer_size => $self->{write_buffer_size},
        write_high_watermark => $self->{write_high_watermark},
        write_low_watermark  => $self->{write_low_watermark},
        max_sends_per_turn   => $self->{max_sends_per_turn},
        max_connections   => $self->{max_connections},
        heartbeat_timeout => $self->{heartbeat_timeout},
        lifespan_mode            => $self->{lifespan_mode},
        lifespan_startup_timeout => $self->{lifespan_startup_timeout},
        loop_type        => $self->{loop_type},
        workers          => 0,  # Single-worker mode in worker process
    );
    $worker_server->{is_worker} = 1;
    $worker_server->{worker_num} = $worker_num;  # Store for lifespan scope
    $worker_server->{_request_count} = 0;  # Track requests handled

    # Set bound_port from first TCP listener's socket
    for my $entry (@$listen_entries) {
        if ($entry->{spec}{type} eq 'tcp' && $entry->{socket} && $entry->{socket}->can('sockport')) {
            $worker_server->{bound_port} = $entry->{socket}->sockport;
            last;
        }
    }

    # Create the worker's own event loop now, respecting loop_type the same
    # way the single-process run() path does (see _create_loop).
    my $loop = $worker_server->_create_loop;
    $loop->add($worker_server);

    # Build SSL config for this worker (each worker gets its own SSL context post-fork)
    my $ssl_params = $worker_server->_build_ssl_config;

    # Set up graceful shutdown on SIGTERM using IO::Async's signal watching
    # (raw $SIG handlers don't work reliably when the loop is running)
    # Note: Windows doesn't support Unix signals, so this is skipped there
    # Note: We do NOT set up watch_signal(INT) here - workers inherit $SIG{INT}='IGNORE'
    #       from parent, so they ignore SIGINT (including Ctrl-C). Parent sends SIGTERM.
    unless (WIN32) {
        my $shutdown_triggered = 0;
        $loop->watch_signal(TERM => sub {
            return if $shutdown_triggered;
            $shutdown_triggered = 1;
            $worker_server->adopt_future(
                $worker_server->shutdown->on_done(sub {
                    $loop->stop;
                })->on_fail(sub {
                    my ($error) = @_;
                    $worker_server->_log(error => "shutdown error: $error");
                    $loop->stop;  # Still stop even on error
                })
            );
        });
    }

    # Run lifespan startup using a proper async wrapper
    my $startup_done = 0;
    my $startup_error;

    my $startup_future = (async sub {
        eval {
            my $startup_result = await $worker_server->_run_lifespan_startup;
            if (!$startup_result->{success}) {
                $startup_error = $startup_result->{message} // 'Lifespan startup failed';
            }
        };
        if ($@) {
            $startup_error = $@;
        }
        $startup_done = 1;
        $loop->stop if $startup_error;  # Stop loop on error
    })->();

    # Use adopt_future instead of retain
    $worker_server->adopt_future($startup_future);

    # Run the loop briefly to let async startup complete
    $loop->loop_once while !$startup_done;

    if ($startup_error) {
        $self->_log(error => "Worker $worker_num ($$): startup failed: $startup_error");
        for my $entry (@$listen_entries) {
            close($entry->{socket}) if $entry->{socket};
        }
        exit(2);  # Exit code 2 = startup failure (don't respawn)
    }

    # Create IO::Async::Listener for each inherited socket
    weaken(my $weak_server = $worker_server);

    for my $entry (@$listen_entries) {
        next unless $entry->{socket};
        my $spec = $entry->{spec};

        # Build SSL config for TCP listeners if needed
        my $use_ssl = ($ssl_params && $spec->{type} eq 'tcp');

        # Worker TLS is upgraded in on_stream, after ordinary socket accept.
        my $listener = PAGI::Server::Listener->new(
            handle => $entry->{socket},
            on_stream => sub {
                my ($listener, $stream) = @_;
                return unless $weak_server;

                if ($use_ssl) {
                    $loop->SSL_upgrade(
                        handle        => $stream,
                        SSL_server    => 1,
                        SSL_reuse_ctx => $worker_server->{_ssl_ctx},
                    )->on_done(sub {
                        $weak_server->_on_connection($stream, $spec) if $weak_server;
                    })->on_fail(sub {
                        my ($failure) = @_;
                        $weak_server->_log(debug => "SSL handshake failed: $failure")
                            if $weak_server;
                    });
                } else {
                    $weak_server->_on_connection($stream, $spec);
                }
            },
        );

        $worker_server->add_child($listener);

        # Configure accept error handler - try but ignore if it fails
        eval {
            $listener->configure(
                on_accept_error => sub {
                    my ($listener, $error) = @_;
                    return unless $weak_server;
                    $weak_server->_on_accept_error($error);
                },
            );
        };
        # Silently ignore configuration errors in workers
    }

    # Set up heartbeat writer: periodically signal liveness to parent
    if ($heartbeat_wr) {
        my $interval = ($worker_server->{heartbeat_timeout} || 50) / 5;
        my $hb_timer = IO::Async::Timer::Periodic->new(
            interval => $interval,
            on_tick  => sub {
                syswrite($heartbeat_wr, "\x00", 1);
            },
        );
        $worker_server->add_child($hb_timer);
        $hb_timer->start;
    }

    $worker_server->{running} = 1;

    # Run the event loop
    $loop->run;

    # Clean up FDs before exit
    close($heartbeat_wr) if $heartbeat_wr;
    for my $entry (@$listen_entries) {
        close($entry->{socket}) if $entry->{socket};
    }
    exit(0);
}

sub _on_connection {
    my ($self, $stream, $listener_spec) = @_;

    weaken(my $weak_self = $self);

    # Check if we're at capacity
    my $max = $self->effective_max_connections;
    if ($self->connection_count >= $max) {
        # Over capacity - send 503 and close
        $self->_send_503_and_close($stream);
        return;
    }

    # Detect ALPN-negotiated protocol from TLS handle
    my $alpn_protocol;
    if ($self->{tls_enabled} && $self->{http2_enabled}) {
        my $handle = $stream->write_handle // $stream->read_handle;
        if ($handle && $handle->can('alpn_selected')) {
            $alpn_protocol = eval { $handle->alpn_selected };
        }
    }

    my $conn = PAGI::Server::Connection->new(
        stream            => $stream,
        app               => $self->{app},
        protocol          => $self->{protocol},
        server            => $self,
        extensions        => $self->{extensions},
        state             => $self->{state},
        tls_enabled       => $self->{tls_enabled} // 0,
        timeout           => $self->{timeout},
        request_timeout   => $self->{request_timeout},
        body_min_rate     => $self->{body_min_rate},
        body_rate_grace   => $self->{body_rate_grace},
        ws_idle_timeout   => $self->{ws_idle_timeout},
        sse_idle_timeout  => $self->{sse_idle_timeout},
        ws_close_timeout  => $self->{ws_close_timeout},
        max_body_size     => $self->{max_body_size},
        access_log        => $self->{access_log},
        _access_log_formatter => $self->{_access_log_formatter},
        max_receive_queue => $self->{max_receive_queue},
        max_disconnect_receives => $self->{max_disconnect_receives},
        max_ws_frame_size => $self->{max_ws_frame_size},
        sync_file_threshold => $self->{sync_file_threshold},
        validate_events   => $self->{validate_events},
        read_buffer_size  => $self->{read_buffer_size},
        write_buffer_size => $self->{write_buffer_size},
        write_high_watermark => $self->{write_high_watermark},
        write_low_watermark  => $self->{write_low_watermark},
        transport_type    => ($listener_spec && $listener_spec->{type}) // 'tcp',
        transport_path    => ($listener_spec ? $listener_spec->{path} : undef),
        ($self->{http2_enabled} ? (
            h2_protocol   => $self->{http2_protocol},
            alpn_protocol => $alpn_protocol,
            h2c_enabled   => $self->{h2c_enabled} // 0,
        ) : ()),
    );

    # Track the connection (O(1) hash insert)
    $self->{connections}{refaddr($conn)} = $conn;
    $self->_start_write_timeout_sweep;

    # Configure stream with callbacks BEFORE adding to loop
    $conn->start;

    # Add stream to the loop so it can read/write
    $self->add_child($stream);
}

sub _send_503_and_close {
    my ($self, $stream) = @_;

    my $body = "503 Service Unavailable - Server at capacity\r\n";
    my $response = join("\r\n",
        "HTTP/1.1 503 Service Unavailable",
        "Content-Type: text/plain",
        "Content-Length: " . length($body),
        "Connection: close",
        "Retry-After: 5",
        "Date: " . $self->{protocol}->format_date,
        "",
        $body
    );

    # Configure stream with minimal on_read handler (required by IO::Async)
    $stream->configure(
        on_read => sub { 0 },  # Ignore any incoming data
    );

    # Add stream to loop so it can write
    $self->add_child($stream);

    # Write response and close
    $stream->write($response);
    $stream->close_when_empty;

    $self->_log(warn => "Connection rejected: at capacity (" . $self->connection_count . "/" . $self->effective_max_connections . ")");
}

sub _on_accept_error {
    my ($self, $error) = @_;

    # EMFILE = "Too many open files" - we're out of file descriptors
    # ENFILE = System-wide FD limit reached
    if ($error =~ /Too many open files|EMFILE|ENFILE/i) {
        # Only log the first EMFILE in a burst (when we're not already paused)
        unless ($self->{_accept_paused}) {
            $self->_log(warn => "Accept error (FD exhaustion): $error - pausing accept for 100ms");
        }

        # Pause accepting for a short time to let connections drain
        $self->_pause_accepting(0.1);
    }
    else {
        # Log other accept errors but don't crash
        $self->_log(error => "Accept error: $error");
    }
}

sub _pause_accepting {
    my ($self, $duration) = @_;

    return if $self->{_accept_paused};
    $self->{_accept_paused} = 1;

    # Cancel any existing timer before creating new one
    if ($self->{_accept_pause_timer}) {
        $self->loop->unwatch_time($self->{_accept_pause_timer});
        delete $self->{_accept_pause_timer};
    }

    # Temporarily disable all listeners
    for my $entry (@{$self->{_listen_entries} // []}) {
        my $listener = $entry->{listener};
        if ($listener && $listener->read_handle) {
            $listener->want_readready(0);
        }
    }
    # Backward compat: also pause $self->{listener} if not in entries
    if ($self->{listener} && !$self->{_listen_entries}) {
        $self->{listener}->want_readready(0) if $self->{listener}->read_handle;
    }

    # Re-enable after duration
    weaken(my $weak_self = $self);
    my $timer_id = $self->loop->watch_time(after => $duration, code => sub {
        return unless $weak_self && $weak_self->{running};
        $weak_self->{_accept_paused} = 0;
        delete $weak_self->{_accept_pause_timer};

        # Resume all listeners
        for my $entry (@{$weak_self->{_listen_entries} // []}) {
            my $listener = $entry->{listener};
            if ($listener && $listener->read_handle) {
                $listener->want_readready(1);
            }
        }
        # Backward compat
        if ($weak_self->{listener} && !$weak_self->{_listen_entries}) {
            $weak_self->{listener}->want_readready(1) if $weak_self->{listener}->read_handle;
        }

        $weak_self->_log(debug => "Accept resumed after FD exhaustion pause");
    });

    $self->{_accept_pause_timer} = $timer_id;
}

# max_sends_per_turn. Awaiting a send returns to the loop only when the send
# has to wait, so a response streamed in small sends runs until its buffer is
# full, and many of them, runnable together, run back to back while every
# other connection waits. The server therefore counts the sends that carry
# data and leave their scope open -- a body send with more, an SSE event or
# comment, a WebSocket message -- on HTTP/1.1 and HTTP/2 alike. Past the count
# such a send has still done all its work; what waits is its Future, until the
# loop has polled its other connections and its scope's turn has come.
#
# The count itself is in PAGI::Server::Connection, at each of those sends,
# once its bytes are written (or discarded, for a response that has no body
# on the wire: to HEAD, or with status 204 or 304):
#
#     ++$server->{_paced_sends} > $server->{max_sends_per_turn}
#
# It is written out at each site and not put behind one call as a performance
# optimization: it is on the path of every streamed send, where a method call
# costs more than the count itself. With the limit at 0 nothing is counted.
#
# A paced send found the count spent. The scopes whose sends wait are served
# after the loop's next poll whether or not this send becomes one of them, so
# the count and every scope's unheld sends start afresh after each turn in
# which the count was spent. Until it is spent the count runs on from one
# turn to the next, so a quiet worker spends it too, every max_sends_per_turn
# sends, and a scope that sends more than UNHELD_SENDS_PER_SCOPE times in
# that turn has a send held until the next. Returns nothing
# for a scope's first UNHELD_SENDS_PER_SCOPE such sends since the last
# serving; after that, the Future the send waits on. $owner is the scope's
# state (a connection, or an HTTP/2 stream's state); it joins the queue once,
# however many of its sends wait.
sub _budget_spent {
    my ($self, $owner) = @_;
    $self->_serve_paced_sends_soon;
    my $round = $self->{_paced_round} //= 0;
    if (($owner->{_paced_round} // -1) != $round) {
        $owner->{_paced_round}  = $round;
        $owner->{_paced_unheld} = 0;
    }
    return if ++$owner->{_paced_unheld} <= UNHELD_SENDS_PER_SCOPE;
    my $waits = $owner->{_paced_waits} //= [];
    if (!@$waits) {
        my $scopes = $self->{_paced_scopes} //= [];
        push @$scopes, $owner;
        weaken($scopes->[-1]);   # a scope that has gone frees its place
    }
    push @$waits, my $wait = $self->loop->new_future;
    return $wait;
}

# Arranges one serving after the loop's next poll. A later queued from an I/O
# callback runs in that same turn, before the loop polls again, so it takes a
# second one, queued from the first, to get past the poll; from inside a
# serving one is enough.
sub _serve_paced_sends_soon {
    my ($self) = @_;
    return if $self->{_paced_serving_soon};
    $self->{_paced_serving_soon} = 1;
    weaken(my $weak_self = $self);
    my $serve = sub { $weak_self->_serve_paced_sends if $weak_self };
    my $loop = $self->loop;
    return $loop->later($serve) if $self->{_paced_serving};
    $loop->later(sub { $loop->later($serve) });
    return;
}

# One serving: the count starts again from zero, and the waiting scopes are
# taken first in, first out. Resolving a scope's sends runs its application at
# once, and what it sends counts, so the scope at the head may use the whole
# count; each scope served counts as one even if it sends nothing more. The
# scopes not reached wait for the serving after the next poll.
sub _serve_paced_sends {
    my ($self) = @_;
    $self->{_paced_serving_soon} = 0;
    $self->{_paced_sends} = 0;
    $self->{_paced_round}++;
    my $scopes = $self->{_paced_scopes} or return;
    local $self->{_paced_serving} = 1;
    my $limit = $self->{max_sends_per_turn};
    # With the limit turned off since they were held, every scope is served.
    while (@$scopes && (!$limit || $self->{_paced_sends} < $limit)) {
        my $owner = shift @$scopes or next;              # the scope has gone
        my $waits = delete $owner->{_paced_waits} or next;   # settled when it ended
        $self->{_paced_sends}++;
        PAGI::Server::Connection::_wake_io_waiters($self, $waits);
    }
    $self->_serve_paced_sends_soon if @$scopes;
    return;
}

# Called when a request completes (for max_requests tracking)
sub _on_request_complete {
    my ($self) = @_;

    return unless $self->{is_worker};
    return unless $self->{max_requests} && $self->{max_requests} > 0;

    $self->{_request_count}++;

    if ($self->{_request_count} >= $self->{max_requests}) {
        return if $self->{_max_requests_shutdown_triggered};  # Prevent duplicate shutdowns
        $self->{_max_requests_shutdown_triggered} = 1;
        $self->_log(info => "reached max_requests ($self->{max_requests}), shutting down");
        # Initiate graceful shutdown (finish current connections, then exit)
        $self->adopt_future(
            $self->shutdown->on_done(sub {
                $self->loop->stop;
            })->on_fail(sub {
                my ($error) = @_;
                $self->_log(error => "max_requests shutdown error: $error");
                $self->loop->stop;  # Still stop even on error
            })
        );
    }
}

# Lifespan Protocol Implementation

async sub _run_lifespan_startup {
    my ($self) = @_;

    # Create lifespan scope
    my $scope = {
        type => 'lifespan',
        pagi => {
            version      => '0.7',
            spec_version => '0.3',
            is_worker    => $self->{is_worker} // 0,
            worker_num   => $self->{worker_num},  # undef for single-worker, 1-N for multi-worker
        },
        state => $self->{state},  # App can populate this
    };

    # Create receive/send for lifespan protocol
    my @send_queue;
    my $receive_pending;
    my $startup_complete = Future->new;

    $self->{lifespan_phase} = 'startup_pending';

    # $receive for the app - returns events from the server
    my $receive = sub {
        if (@send_queue) {
            return Future->done(shift @send_queue);
        }
        $receive_pending = Future->new;
        return $receive_pending;
    };

    # $send for the app - handles app responses
    my $send = async sub  {
        my ($event) = @_;
        my $type = $event->{type} // '';

        PAGI::Server::EventValidator::validate_lifespan_send($event);
        $self->{lifespan_phase} = PAGI::Server::EventValidator::advance_lifespan(
            $self->{lifespan_phase}, $event);

        if ($type eq 'lifespan.startup.complete') {
            $startup_complete->done({ success => 1 });
        }
        elsif ($type eq 'lifespan.startup.failed') {
            my $message = $event->{message} // '';
            $startup_complete->done({ success => 0, message => $message });
        }
        elsif ($type eq 'lifespan.shutdown.complete') {
            # Store for shutdown handling
            $self->{shutdown_complete} = 1;
            if ($self->{shutdown_pending}) {
                $self->{shutdown_pending}->done({ success => 1 });
            }
        }
        elsif ($type eq 'lifespan.shutdown.failed') {
            my $message = $event->{message} // '';
            $self->{shutdown_complete} = 1;
            if ($self->{shutdown_pending}) {
                $self->{shutdown_pending}->done({ success => 0, message => $message });
            }
        }

        return;
    };

    # Queue the startup event
    push @send_queue, { type => 'lifespan.startup' };
    if ($receive_pending && !$receive_pending->is_ready) {
        my $f = $receive_pending;
        $receive_pending = undef;
        $f->done(shift @send_queue);
    }

    # Shutdown only needs the queue and pending receive. Storing the send
    # closure here would keep the server alive through its own callback.
    $self->{lifespan_send_queue} = \@send_queue;
    $self->{lifespan_receive_pending} = \$receive_pending;

    # Start the lifespan app handler
    # We run it in the background and wait for startup.complete
    my $app_future = (async sub {
        my $caught;
        {
            local $@;
            my $ok = eval {
                await $self->{app}->($scope, $receive, $send);
                1;
            };
            $caught = $@ unless $ok;
        }
        my $err = defined $caught ? PAGI::Server::_Diagnostic::text($caught) : undef;

        if (!$startup_complete->is_ready) {
            # The app finished -- by returning cleanly OR by throwing -- without
            # ever signalling startup.
            my $detail;
            if (defined $err) { ($detail = $err) =~ s/\s+\z//; }

            if (($self->{lifespan_mode} // 'auto') eq 'on') {
                # 'on' requires lifespan: a decline (a raise, or a clean return
                # that never signalled startup) is a fatal startup failure rather
                # than "continue without it".
                my $why = defined $detail
                    ? "the application raised: $detail"
                    : "the application returned without signalling startup";
                $startup_complete->done({ success => 0,
                    message => "lifespan_mode is 'on' but $why" });
            }
            else {
                # auto: continue without lifespan. This matches Uvicorn/Hypercorn
                # "auto"; an app may decline by returning on the lifespan scope or
                # by dying on it.
                #
                # Report it either way: an application whose lifespan handler is
                # silently not being reached has nothing else to tell it apart
                # from one that never had a handler. The raised message is kept
                # because a genuine startup failure can wear a decline as a
                # disguise -- that is the blind spot strict mode exists to close.
                #
                # The file and line Perl appends to a bare die are dropped: an
                # assertion on the scope type is the idiomatic way to decline
                # (the spec resolves a raise and a clean return identically), so
                # a location here points at ordinary, correct code. Strict mode
                # keeps them, because there the same raise is a fatal failure.
                my $shown = $detail;
                $shown =~ s/ at \S+ line \d+\.?\z// if defined $shown;

                my $msg = 'not supported, continuing without it';
                $msg .= " (application raised: $shown)" if defined $shown;
                $self->_startup_note(lifespan => $msg);
                $startup_complete->done({ success => 1, lifespan_supported => 0 });
            }
        }
        elsif (defined $err) {
            # The app's long-lived lifespan task failed AFTER startup completed.
            # Surface it at error level rather than swallowing it silently, so a
            # crashed background task is visible to operators.
            $self->_log(error => "Lifespan app failed after startup: $err");
        }
        # else: the app returned cleanly after startup completed -- the handler
        # simply exited early; nothing to do.
    })->();

    # Keep the app future so we can trigger shutdown later
    $self->{lifespan_app_future} = $app_future;
    # Use adopt_future instead of retain for proper error handling
    $self->adopt_future($app_future);

    # Wait for startup complete, bounded by lifespan_startup_timeout so a hung
    # lifespan handler (one that neither signals startup nor returns) cannot
    # block the server forever. The constructor and configure() both reject a
    # value of 0, so this bound always applies -- the PAGI Lifespan spec
    # requires that a server must not block startup indefinitely.
    # without_cancel keeps $startup_complete pending on timeout, so a late
    # signal cannot croak.
    my $startup_timeout = $self->{lifespan_startup_timeout} // 30;
    my $timeout_f = $self->loop->delay_future(after => $startup_timeout)
        ->then(sub { Future->done(undef) });
    my $result = await Future->wait_any($startup_complete->without_cancel, $timeout_f);
    if (!defined $result) {
        my $message = "Lifespan startup timed out after ${startup_timeout}s";
        $self->_log(error => $message);
        return { success => 0, message => $message };
    }

    # Track if lifespan is supported
    $self->{lifespan_supported} = $result->{lifespan_supported} // 1;

    return $result;
}

sub _cancel_lifespan_app {
    my ($self) = @_;
    my $app = $self->{lifespan_app_future};
    $app->cancel if $app && !$app->is_ready;
}

async sub _run_lifespan_shutdown {
    my ($self) = @_;

    # If lifespan is not supported or no lifespan was started, just return success
    return { success => 1 } unless $self->{lifespan_supported};
    return { success => 1 } unless $self->{lifespan_send_queue};

    $self->{shutdown_pending} = $self->loop->new_future;

    # Queue the shutdown event
    my $send_queue = $self->{lifespan_send_queue};
    my $receive_pending_ref = $self->{lifespan_receive_pending};

    $self->{lifespan_phase} = 'shutdown_pending';
    push @$send_queue, { type => 'lifespan.shutdown' };

    # Trigger pending receive if waiting
    if ($$receive_pending_ref && !$$receive_pending_ref->is_ready) {
        my $f = $$receive_pending_ref;
        $$receive_pending_ref = undef;
        $f->done(shift @$send_queue);
    }

    # Wait for shutdown complete (with timeout to prevent hanging)
    my $timeout = $self->{shutdown_timeout} // 30;
    my $timeout_f = $self->loop->delay_future(after => $timeout);

    my $result = await Future->wait_any($self->{shutdown_pending}, $timeout_f);

    # wait_any cancels the loser, so both futures are ready either way.
    if ($timeout_f->is_done) {
        $self->_cancel_lifespan_app;
        return { success => 0, message => "Lifespan shutdown timed out after ${timeout}s" };
    }

    return $result // { success => 1 };
}

async sub shutdown {
    my ($self) = @_;

    return unless $self->{running};
    $self->{running} = 0;
    $self->{shutting_down} = 1;

    # Cancel accept pause timer if active
    if ($self->{_accept_pause_timer}) {
        $self->loop->unwatch_time($self->{_accept_pause_timer});
        delete $self->{_accept_pause_timer};
        $self->{_accept_paused} = 0;
    }

    # Stop accepting new connections on all listeners
    for my $entry (@{$self->{_listen_entries} // []}) {
        eval { $self->remove_child($entry->{listener}) };
    }
    $self->{listener} = undef;

    # Clean up PAGI_REUSE entries for sockets we created (not inherited)
    for my $entry (@{$self->{_listen_entries} // []}) {
        my $key = $entry->{spec}{_reuse_key};
        if ($key && !$self->{_hot_restart_in_progress} && defined $ENV{PAGI_REUSE}) {
            $ENV{PAGI_REUSE} =~ s/(?:^|,)\Q$key\E//;
            delete $OWNED_REUSE_FDS{ $entry->{spec}{_reuse_fd} }
                if defined $entry->{spec}{_reuse_fd};
            $ENV{PAGI_REUSE} =~ s/^,// if defined $ENV{PAGI_REUSE};
        }
    }

    # Clean up Unix socket files (only those we created, not inherited)
    for my $entry (@{$self->{_listen_entries} // []}) {
        if ($entry->{spec}{type} eq 'unix'
            && !$entry->{spec}{_inherited}
            && -e $entry->{spec}{path}) {
            unlink $entry->{spec}{path};
        }
    }
    $self->{_listen_entries} = [];

    # Wait for active connections to drain, then for their applications to
    # return -- both within the one shutdown_timeout (graceful shutdown)
    my $deadline = Time::HiRes::time() + ($self->{shutdown_timeout} // 30);
    await $self->_drain_connections;
    await $self->_wait_for_applications($deadline);

    # Run lifespan shutdown
    my $shutdown_result = await $self->_run_lifespan_shutdown;

    if (!$shutdown_result->{success}) {
        my $message = $shutdown_result->{message} // 'Lifespan shutdown failed';
        $self->_log(warn => "PAGI Server shutdown warning: $message");
    }

    # The large-file worker pool is one per loop, shared by the servers on
    # it: the last of them to stop takes the workers with it, so none
    # outlives the servers that used it.
    if (my $loop = $self->loop) {
        my $others_running = grep {
            $_->isa('PAGI::Server') && refaddr($_) != refaddr($self) && $_->{running}
        } $loop->notifiers;
        PAGI::Server::AsyncFile->cleanup($loop) unless $others_running;
    }
    $self->_stop_write_timeout_sweep;

    return $self;
}

# write_timeout: one sweep per server, started with its first connection,
# closes every connection whose queued bytes the client has taken none of for
# write_timeout seconds. With nothing queued a connection is never touched.
sub _start_write_timeout_sweep {
    my ($self) = @_;
    return if $self->{_write_sweep} || !$self->{write_timeout};
    my $limit = $self->{write_timeout};
    weaken(my $weak_self = $self);
    my $timer = IO::Async::Timer::Periodic->new(
        interval => $limit / 2 < 1 ? $limit / 2 : 1,
        on_tick  => sub { $weak_self->_sweep_write_timeouts if $weak_self },
    );
    $self->{_write_sweep} = $timer;
    $self->add_child($timer);
    $timer->start;
    return;
}

sub _sweep_write_timeouts {
    my ($self) = @_;
    my $now = Time::HiRes::time();
    for my $conn (values %{ $self->{connections} }) {
        $conn->_h2_reset_write_stalled_streams($now, $self->{write_timeout});
        $conn->_close_if_write_stalled($now, $self->{write_timeout});
    }
    return;
}

sub _stop_write_timeout_sweep {
    my ($self) = @_;
    my $timer = delete $self->{_write_sweep} or return;
    $timer->stop if $timer->is_running;
    $self->remove_child($timer);
    return;
}

# A scope's application Future, adopted for error handling and remembered
# until it completes, so a shutdown can give each application until its
# deadline to return (see _drain_connections).
sub _adopt_scope_future {
    my ($self, $future) = @_;
    $self->adopt_future($future);
    my $key = refaddr($future);
    $self->{_scope_futures}{$key} = $future;
    $future->on_ready(sub { delete $self->{_scope_futures}{$key} if $self });
    return $future;
}

# The connections are closed; their applications may still be running the
# cleanup their disconnect started (saving state, telling another service).
# They get until the shutdown deadline to return, so that lifespan.shutdown
# comes after them; one still running then is left, with a warn line. The
# wait is a Future the applications' own on_ready callbacks count down, so
# the deadline never cancels an application.
async sub _wait_for_applications {
    my ($self, $deadline) = @_;
    my @running = grep { !$_->is_ready } values %{ $self->{_scope_futures} || {} };
    return unless @running;
    my $all_returned = $self->loop->new_future;
    my $pending = @running;
    $_->on_ready(sub { $all_returned->done if !--$pending && !$all_returned->is_ready })
        for @running;
    my $left = $deadline - Time::HiRes::time();
    await Future->wait_any(
        $all_returned,
        $self->loop->delay_future(after => $left > 0 ? $left : 0),
    );
    my $still = grep { !$_->is_ready } @running;
    $self->_log(warn => "Shutdown timeout: $still application"
        . ($still == 1 ? '' : 's') . " still running after shutdown_timeout") if $still;
    return;
}

# Wait for active connections to complete, with timeout
# Uses event-driven approach: Connection._close() signals when last one closes
async sub _drain_connections {
    my ($self) = @_;

    my $timeout = $self->{shutdown_timeout} // 30;
    my $loop = $self->loop;

    # Every accepted WebSocket is told first, on either transport: a Close 1012
    # ("Service Restart"), so its client sees a planned restart rather than a
    # dropped connection, and its application gets the same code.
    $_->_close_websockets_for_shutdown for values %{$self->{connections}};

    # First, close all idle connections immediately (not processing a request)
    # Keep-alive connections waiting for next request should be closed
    my @idle = grep { !$_->has_requests_in_flight } values %{$self->{connections}};
    for my $conn (@idle) {
        $conn->_handle_disconnect_and_close('server_shutdown', sync => 1);
    }

    # Also close long-lived connections (SSE, WebSocket) immediately
    # These never become "idle" so would wait for full timeout otherwise
    my @longlived = grep { $_->is_long_lived } values %{$self->{connections}};
    for my $conn (@longlived) {
        $conn->_handle_disconnect_and_close('server_shutdown', sync => 1);
    }

    # Whatever is left is still answering a request. An HTTP/2 peer is told so
    # now (RFC 9113 section 6.8: GOAWAY names the last stream taken up), so it
    # stops opening streams on a connection that is about to go while the ones
    # it already has finish. A no-op on HTTP/1.1, which has no such frame.
    $_->_h2_announce_shutdown for values %{$self->{connections}};

    # If all connections are now closed, we're done
    return if keys %{$self->{connections}} == 0;

    # Create a Future that Connection._close() will resolve when last one closes
    $self->{drain_complete} = $loop->new_future;

    # Wait for either: all connections close OR timeout
    my $timeout_f = $loop->delay_future(after => $timeout);

    await Future->wait_any($self->{drain_complete}, $timeout_f);

    # Brief pause to let any final socket writes flush
    # (stream->write is async; data may still be in kernel buffer)
    await $loop->delay_future(after => 0.05) if keys %{$self->{connections}} == 0;

    # If timeout won (connections still remain), force close them
    if (keys %{$self->{connections}} > 0) {
        my $remaining = scalar keys %{$self->{connections}};
        $self->_log(warn => "Shutdown timeout: force-closing $remaining active connections");

        for my $conn (values %{$self->{connections}}) {
            # A WebSocket accepted while the drain ran gets its Close too.
            $conn->_close_websockets_for_shutdown if $conn;
            # The same ending the two passes above give, so a scope cut short
            # by the timeout still names why it ended (Www.pod: a scope the
            # server ends reports the reason) instead of being torn out from
            # under an application that still sees a connected object.
            $conn->_handle_disconnect_and_close('server_shutdown', sync => 1) if $conn;
        }
    }

    delete $self->{drain_complete};

    return;
}

# --- Access log format compiler ---

my %ACCESS_LOG_PRESETS = (
    clf      => '%h - - [%t] "%m %U%q" %s %ds',
    combined => '%h - - [%t] "%r" %s %b "%{Referer}i" "%{User-Agent}i"',
    common   => '%h - - [%t] "%r" %s %b',
    tiny     => '%m %U%q %s %Dms',
);

sub _compile_access_log_format {
    my ($class_or_self, $format) = @_;

    # json is a record, not a format string: no atoms to compile.
    if ($format eq 'json') {
        die "access_log_format 'json' requires Cpanel::JSON::XS, which is not installed\n"
            unless PAGI::Server::JSONLog::available();
        return \&PAGI::Server::JSONLog::access;
    }

    # Resolve preset names
    my $preset = exists $ACCESS_LOG_PRESETS{$format};
    if ($preset) {
        $format = $ACCESS_LOG_PRESETS{$format};
    }

    # Parse format string into a list of fragments (closures or literal strings)
    my @fragments;
    my $pos = 0;
    my $len = length($format);

    while ($pos < $len) {
        my $ch = substr($format, $pos, 1);

        if ($ch eq '%') {
            $pos++;
            last if $pos >= $len;

            my $next = substr($format, $pos, 1);

            if ($next eq '%') {
                # Literal percent
                push @fragments, '%';
                $pos++;
            }
            elsif ($next eq '{') {
                # Header extraction: %{Name}i
                my $end = index($format, '}', $pos);
                die "Unterminated %{...} in access log format\n" if $end < 0;
                my $header_name = substr($format, $pos + 1, $end - $pos - 1);
                $pos = $end + 1;

                # Must be followed by 'i' (request header)
                die "Expected 'i' after %{$header_name} in access log format\n"
                    if $pos >= $len || substr($format, $pos, 1) ne 'i';
                $pos++;

                my $lc_name = lc($header_name);
                push @fragments, sub {
                    my ($info) = @_;
                    for my $h (@{$info->{request_headers}}) {
                        return $h->[1] if lc($h->[0]) eq $lc_name;
                    }
                    return '-';
                };
            }
            else {
                # Simple atom
                my $atom = $next;
                $pos++;

                my $frag = _access_log_atom($atom);
                push @fragments, $frag;
            }
        }
        else {
            # Literal text: collect until next %
            my $next_pct = index($format, '%', $pos);
            if ($next_pct < 0) {
                push @fragments, substr($format, $pos);
                $pos = $len;
            }
            else {
                push @fragments, substr($format, $pos, $next_pct - $pos);
                $pos = $next_pct;
            }
        }
    }

    # Build a single closure from fragments
    return sub {
        my ($info) = @_;
        my $line = join('', map { ref $_ ? $_->($info) : $_ } @fragments);
        $line .= " disconnect_reason=$info->{disconnect_reason}" if $preset && $info->{disconnect_reason};
        return $line;
    };
}

sub _access_log_atom {
    my ($atom) = @_;

    my %atoms = (
        h => sub { $_[0]->{client_ip} // '-' },
        l => sub { '-' },
        u => sub { '-' },
        t => sub { $_[0]->{timestamp} // '-' },
        r => sub {
            my $i = $_[0];
            my $uri = $i->{path} // '/';
            my $qs = $i->{query};
            $uri .= "?$qs" if defined $qs && length $qs;
            sprintf('%s %s HTTP/%s', $i->{method} // '-', $uri, $i->{http_version} // '1.1');
        },
        m => sub { $_[0]->{method} // '-' },
        U => sub { $_[0]->{path} // '/' },
        q => sub {
            my $qs = $_[0]->{query};
            (defined $qs && length $qs) ? "?$qs" : '';
        },
        H => sub { 'HTTP/' . ($_[0]->{http_version} // '1.1') },
        s => sub { $_[0]->{status} // '-' },
        X => sub { $_[0]->{disconnect_reason} // '-' },
        b => sub {
            my $size = $_[0]->{size} // 0;
            $size ? $size : '-';
        },
        B => sub { $_[0]->{size} // 0 },
        d => sub { sprintf('%.3f', $_[0]->{duration} // 0) },
        D => sub { int(($_[0]->{duration} // 0) * 1_000_000) },
        T => sub { int($_[0]->{duration} // 0) },
    );

    if (my $frag = $atoms{$atom}) {
        return $frag;
    }

    die "Unknown access log format atom '%$atom'\n";
}

sub port {
    my ($self) = @_;

    return $self->{bound_port} // $self->{port};
}

sub socket_path {
    my ($self) = @_;
    for my $listener (@{$self->{listeners} // []}) {
        return $listener->{path} if $listener->{type} eq 'unix';
    }
    return undef;
}

sub listeners {
    my ($self) = @_;
    return $self->{listeners} // [];
}

sub is_running {
    my ($self) = @_;

    return $self->{running} ? 1 : 0;
}

sub connection_count {
    my ($self) = @_;

    return scalar keys %{$self->{connections}};
}

sub effective_max_connections {
    my ($self) = @_;

    # If explicitly set, use that; otherwise default to 1000
    # (Same default as Mojolicious - simple, predictable, no platform-specific hacks)
    return $self->{max_connections} && $self->{max_connections} > 0
        ? $self->{max_connections}
        : 1000;
}

1;

__END__

=head1 PERFORMANCE

=head2 Optional response header validation

Set C<PAGI_SERVER_XS=1> before loading the server to use
L<PAGI::Server::XS> 0.002 or later for HTTP response start headers.
An explicit opt-in requires a working installation at startup.
The default is Perl. Invalid or unsupported inputs always go through
the Perl validator for the same checks and diagnostics. Serialization
and event sequencing stay in Perl. This setting is independent of
C<PAGI_FUTURE_XS>.

=head2 Future::XS

Opt-in, and it needs Future::XS 0.16 or later. Set C<PAGI_FUTURE_XS=1>, or
pass C<--future-xs> to C<pagi-server>, to run Future on L<Future::XS> (install
it with C<cpanm Future::XS>); the server dies at startup if you ask for it and
it is not installed, or is older than 0.16. Without the
opt-in, PAGI::Server sets C<PERL_FUTURE_NO_XS=1> when it compiles, unless you
set that variable yourself.

Future reads C<PERL_FUTURE_NO_XS> once, when it is compiled, and uses XS
whenever it is installed unless the variable is set. C<pagi-server> and
L<PAGI::Server::Runner> load PAGI::Server before anything that loads Future,
so the default holds there. A program that loads Future itself before
PAGI::Server gets whatever Future chose. The startup block reports
C<future_xs on> or C<future_xs off>.

Why 0.16: before it, Future::XS warns C<lost a sequence Future> whenever a
C<without_cancel> observer is dropped before its original resolves, which is
what C<< Future->wait_any($work, $conn->disconnect_future) >> does on every race
the work wins; Future::PP is silent for the same code. 0.16 fixes it
(RT #181389).

PAGI::Server is designed as a reference implementation prioritizing spec
compliance and code clarity, yet delivers competitive performance suitable
for production workloads.

=head2 Benchmark Results

Tested on a 2.4 GHz 8-Core Intel Core i9 Mac with 8 workers, using
L<hey|https://github.com/rakyll/hey> against a PAGI hello world
application:

B<Peak Performance (100 concurrent, 10 seconds):>

    Endpoint        Req/sec     p50      p99      Response
    ----------------------------------------------------------------
    / (text)        12,455      7.7ms    13.2ms   13 bytes
    /html           10,932      8.4ms    19.3ms   143 bytes
    /json           9,806       8.8ms    28.2ms   50 bytes
    /greet/:name    10,722      8.9ms    15.4ms   17 bytes (path params)

B<Concurrency Scaling:>

    Concurrent    Req/sec     p50       p99
    -----------------------------------------
    10            9,757       0.9ms     2.1ms
    100           12,100      7.8ms     14.1ms
    500           11,299      43.3ms    63.7ms

B<Sustained Load (30 seconds, 200 concurrent):>

    Requests/sec:    9,934
    Total requests:  298,171
    Latency p99:     39.5ms
    Errors:          0

=head2 Comparison

    Server                  Req/sec     p99 Latency   Notes
    ---------------------------------------------------------------
    PAGI (8 workers)        10-12k      13-40ms       Async, zero errors
    Uvicorn (Python)        10-15k      varies        ASGI reference
    Hypercorn (Python)      8-12k       varies        ASGI
    Starman (Perl)          8-10k       2-3ms*        Sync prefork

    * Starman shows lower latency at low concurrency but experiences
      request timeouts under high concurrent load (500+ connections)
      due to its synchronous prefork model.

=head2 Key Findings

=over 4

=item * B<Keep-alive is essential> - Without it, throughput drops 6x and
port exhaustion errors occur under load.

=item * B<Zero errors under sustained load> - 298k requests over 30 seconds
with no failures when using keep-alive connections.

=item * B<Consistent tail latency> - p99 is typically only 2x p50, indicating
predictable performance without major outliers.

=item * B<JSON overhead> - JSON serialization adds ~20% overhead vs plain text.

=back

PAGI's async architecture handles high concurrency gracefully without
queueing or timeouts, making it well-suited for WebSocket, SSE, and
bursty traffic patterns that would overwhelm traditional prefork servers.

=head2 Worker Tuning

For optimal performance, set C<workers> equal to your CPU core count:

    # Recommended production configuration
    my $server = PAGI::Server->new(
        app     => $app,
        workers => 16,  # Set to number of CPU cores
    );

Guidelines:

=over 4

=item * B<CPU-bound workloads>: workers = CPU cores

=item * B<I/O-bound workloads>: workers = 2 × CPU cores

=item * B<Development>: workers = 0 (single process)

=back

Exceeding 2× CPU cores typically degrades performance due to context
switching overhead.

=head2 System Tuning

For high-concurrency production deployments, ensure adequate system limits:

    # File descriptors (run before starting server)
    ulimit -n 65536

    # Listen backlog (Linux)
    sudo sysctl -w net.core.somaxconn=2048

    # Listen backlog (macOS)
    sudo sysctl -w kern.ipc.somaxconn=2048

PAGI::Server defaults to a listen backlog of 2048, matching Uvicorn's
default. This can be adjusted via the C<listener_backlog> option.

=head2 Event Loop Selection

PAGI::Server works with any L<IO::Async> compatible event loop. If
you are on Linux, its recommended to install L<IO::Async::Loop::EPoll>
because that is the best choice for Linux and if installed will be automatically
used.

For other systems I recommend testing the various backend loop options
and find what works best.   Your notes and updates appreciated.

=cut

=head1 ACCESS LOG FORMAT

The C<access_log_format> option accepts Apache-style format strings or preset
names. Format strings are pre-compiled into closures at server startup for
fast per-request formatting. The C<json> preset is not a format string and
takes no atoms; see L</access_log_format>.

=head2 Format Atoms

=over 4

=item C<%h> - Client IP address

=item C<%l> - Remote logname (always C<->)

=item C<%u> - Remote user (always C<->)

=item C<%t> - CLF timestamp (e.g., C<10/Feb/2026:12:34:56 +0000>)

=item C<%r> - Request line (e.g., C<GET /path?query HTTP/1.1>)

=item C<%m> - Request method

=item C<%U> - URL path (without query string)

=item C<%q> - Query string (with leading C<?>, or empty)

=item C<%H> - Protocol (e.g., C<HTTP/1.1>)

=item C<%s> - Response status code

=item C<%b> - Response body size in bytes (C<-> if zero)

=item C<%B> - Response body size in bytes (C<0> if zero)

=item C<%X> - Disconnect reason (C<-> for a clean end)

The text presets append C<disconnect_reason=...> on interruption.
The JSON preset includes C<disconnect_reason> for those requests.
A request interrupted before response start has no status (C<-> in
text, C<null> in JSON). The byte count describes server output. It
cannot establish how many bytes the peer received.

=item C<%d> - Duration in seconds with 3 decimal places (e.g., C<0.123>)

=item C<%D> - Duration in microseconds (integer)

=item C<%T> - Duration in seconds (integer)

=item C<%{Header}i> - Value of request header (case-insensitive, C<-> if missing)

=item C<%%> - Literal percent sign

=back

=head2 Named Presets

=over 4

=item C<clf> (default)

C<%h - - [%t] "%m %U%q" %s %ds> - PAGI's default format with fractional
second duration.

=item C<combined>

C<%h - - [%t] "%r" %s %b "%{Referer}i" "%{User-Agent}i"> - Apache combined
format with referrer and user agent.

=item C<common>

C<%h - - [%t] "%r" %s %b> - Apache common log format with response size.

=item C<tiny>

C<%m %U%q %s %Dms> - Minimal format showing method, path, status, and
duration in milliseconds.

=back

=head1 RECOMMENDED MIDDLEWARE

For production deployments, consider enabling these middleware components:

=head2 SecurityHeaders

Adds important security headers to all responses. Addresses common security
scanner findings (e.g., nikto, OWASP ZAP).

    use PAGI::Middleware::Builder;

    my $app = builder {
        enable 'SecurityHeaders',
            x_frame_options           => 'DENY',           # Clickjacking protection
            x_content_type_options    => 'nosniff',        # MIME sniffing protection
            content_security_policy   => "default-src 'self'",  # XSS protection
            strict_transport_security => 'max-age=31536000';    # HSTS (HTTPS only)
        $my_app;
    };

Default headers (enabled automatically):

=over 4

=item * X-Frame-Options: SAMEORIGIN

=item * X-Content-Type-Options: nosniff

=item * X-XSS-Protection: 1; mode=block

=item * Referrer-Policy: strict-origin-when-cross-origin

=back

See L<PAGI::Middleware::SecurityHeaders> for full documentation.

=head2 Other Recommended Middleware

=over 4

=item * L<PAGI::Middleware::ContentLength> - Ensures Content-Length header

=item * L<PAGI::Middleware::AccessLog> - Request logging (if not using server's built-in)

=item * L<PAGI::Middleware::RateLimit> - Protection against abuse

=item * L<PAGI::Middleware::CORS> - Cross-origin resource sharing

=item * L<PAGI::Middleware::GZip> - Response compression

=back

=head1 LOOP INTEROPERABILITY

PAGI::Server uses L<IO::Async> as its event loop. When using C<pagi-server>
(the CLI), if L<Future::IO> is installed, it is automatically configured to use
the IO::Async backend. This enables seamless integration with Future::IO-based
libraries like L<Async::Redis>.

=head2 Programmatic Usage

If you're using PAGI::Server programmatically (embedding it in your own
script rather than using pagi-server), you must configure Future::IO
yourself before loading any Future::IO-based libraries:

    #!/usr/bin/env perl
    use strict;
    use warnings;
    use IO::Async::Loop;
    use PAGI::Server;

    # Configure Future::IO BEFORE loading Future::IO-based libraries
    use Future::IO::Impl::IOAsync;

    # Now Future::IO libraries work correctly
    use Async::Redis;

    my $app = sub { ... };

    my $loop = IO::Async::Loop->new;
    my $server = PAGI::Server->new(
        app  => $app,
        port => 8080,
    );

    $loop->add($server);
    $server->listen->get;
    $loop->run;

The ordering is not stylistic. The B<first> call into Future::IO latches an
implementation permanently, so if any code reaches it before you bind one,
the built-in fallback wins and your later bind is refused:

    Unable to set Future::IO implementation to Future::IO::Impl::IOAsync
    as it is already Future::IO::_DefaultImpl

From that point the process cannot be recovered -- every subsequent await
hangs. Bind before you load anything that might call Future::IO.

=head2 Why This Matters

L<Future::IO> provides event loop-agnostic async I/O operations (sleep,
read, write). Libraries built on Future::IO can work with any event loop,
but Future::IO must be told which backend to use.

When using C<pagi-server>, this is handled automatically. When embedding
PAGI::Server, you control the setup and must configure Future::IO explicitly
if you use libraries that depend on it.

Features that require Future::IO configuration:

=over 4

=item * L<PAGI::SSE/every> - Periodic SSE events

=item * L<Async::Redis> - Redis client

=item * Other Future::IO-based libraries

=back

B<Only the first of those reports the problem.> L<PAGI::SSE/every> checks for
a configured implementation and croaks with instructions. Nothing else does:
Future::IO falls back to a built-in implementation whose futures advance only
while C<< ->await >> or C<< ->get >> is running, and under an event loop --
which is exactly the situation inside PAGI::Server -- nothing ever calls
those. The future never completes and the request hangs, with no warning and
no error. If a Future::IO-based library appears to stall for no reason, check
C<$Future::IO::IMPL> first.

=head1 SEE ALSO

L<PAGI::Server::Connection>, L<PAGI::Server::Protocol::HTTP1>,
L<PAGI::Server::Protocol::HTTP2>, L<PAGI::Server::Compliance>,
L<Net::HTTP2::nghttp2>, L<Future::IO>

=head1 AUTHOR

John Napiorkowski E<lt>jjn1056@gmail.comE<gt>

=head1 LICENSE

This library is free software; you can redistribute it and/or modify
it under the same terms as Perl itself.

=cut
