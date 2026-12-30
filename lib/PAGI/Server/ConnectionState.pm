package PAGI::Server::ConnectionState;

use strict;
use warnings;

our $VERSION = '0.003000';

use Scalar::Util qw(weaken);
use PAGI::Server::_Diagnostic ();
use PAGI::Server::_Registration ();

=encoding utf8

=head1 NAME

PAGI::Server::ConnectionState - Scope state for HTTP, WebSocket and SSE

=head1 SYNOPSIS

    my $conn = $scope->{'pagi.connection'};

    my $active = $conn->is_connected;   # snapshot of this scope

    # Register a callback for an abnormal end (client gone, timeout, error)
    $conn->on_disconnect(sub {
        my ($reason, $detail) = @_;
        record_disconnect($reason);
    });

    # ...and its counterpart for a clean finish. Exactly one of the two fires.
    $conn->on_complete(sub {
        record_completion();
    });

    # In a listener, wait without consuming input.
    my $reason = await $conn->end_future;  # undef on a clean end

=head1 DESCRIPTION

The server supplies one C<pagi.connection> per HTTP request, SSE stream or
WebSocket, including a separate object for each HTTP/2 stream. It lets you
observe the end of the scope without consuming request bytes or messages.

Under L<PAGI::Spec::Www/"Interrupted I/O">, an abnormal end fails every
pending and subsequent HTTP and SSE receive. It also fails pending and
subsequent sends on all three scope types.
The failure category is C<pagi.disconnected> and its first detail is the
scope's L</disconnect_reason>. The server records this reason before
resuming a parked reader or writer. Previously settled Futures keep their
results. A WebSocket reader still receives C<websocket.disconnect>.

To wait for either outcome use L</end_future>. To wake an idle subscription
use L</on_end>. The handler owns any outstanding work and cleanup.

=head1 METHODS

=head2 new

    my $conn = PAGI::Server::ConnectionState->new(connection => $connection);

Creates a new connection state object. The C<connection> argument provides
a reference to the parent Connection object for lazy Future creation.

=cut

sub new {
    my ($class, %args) = @_;

    my $self = bless {
        # Connection reference for lazy Future creation (will be weakened)
        _connection => $args{connection},

        # Not weakened: diagnostics must survive the connection going away.
        _server     => $args{server},

        # State
        _connected => 1,
        _reason    => undef,
        _detail    => undef,        # free-text diagnostic for the abnormal end, or undef

        # Optional teardown hook installed by the owning Connection: called as
        # $hook->($self, $detail) exactly once, from abort(), while still active.
        _on_abort  => $args{on_abort},

        # Distinguishes the two terminal states once _connected is false:
        # an abnormal disconnect (false) vs. a clean completion (true).
        _completed => 0,

        # Response progress (HTTP): set when http.response.start is emitted.
        _response_started => 0,

        # Callback registries are allocated by the first registration.
    }, $class;

    # Weaken to avoid circular reference: Connection -> ConnectionState -> Connection
    weaken($self->{_connection}) if $self->{_connection};

    return $self;
}

=head2 is_connected

    my $connected = $conn->is_connected;  # Boolean

Returns a snapshot of this scope. It is true while the scope is active
and false after either a clean or an abnormal end. The underlying socket
may still serve other requests.

Use it before starting expensive work you can skip. The client can leave
between the check and a send. Await each send to learn its result.

=cut

sub is_connected {
    my $self = shift;
    return $self->{_connected} ? 1 : 0;
}

=head2 response_started

    my $started = $conn->response_started;  # 0 or 1

True once the server has started this request's response: an accepted
C<http.response.start> (from the application, a framework, a middleware, or a
server-synthesized error/backstop response), an accepted C<websocket.accept>, or
an accepted C<sse.start> (L<PAGI::Spec::Www/"Meaning per scope">).
A true value alone cannot tell you whether the server accepted a session
or started a refusal. Await the accept or start send before treating the
session as established.

=cut

sub response_started { return $_[0]->{_response_started} ? 1 : 0 }

# Server-internal: called from the send path when this scope's response starts:
# http.response.start, websocket.accept or sse.start.
sub _mark_response_started { $_[0]->{_response_started} = 1; return }

=head2 response_complete

    my $done = $conn->response_complete;   # 0 or 1

Returns true (C<1>) once this request has reached the clean C<completed>
terminal state, false (C<0>) while still active and false after an abnormal
end. Queuing the final event leaves the scope active while its output is
pending. Completion records the server's work. It cannot establish that
the client received the response. See L<PAGI::Spec::Www/"Meaning per scope">.

=cut

sub response_complete { return $_[0]->{_completed} ? 1 : 0 }

=head2 disconnect_reason

    my $reason = $conn->disconnect_reason;  # String or undef

Returns the disconnect reason string, or C<undef> if still connected B<or if the
request completed normally> -- every reason below describes an abnormal end.

Standard reason strings:

=over 4

=item * C<client_closed> - The client left during a request, including an HTTP/2 stream reset

=item * C<client_timeout> - Client stopped responding (read timeout)

=item * C<idle_timeout> - Connection or stream idle too long, before a request arrived or mid-stream on a quiet WebSocket or SSE session

=item * C<keepalive_timeout> - Keep-alive connection idled out between requests, or a WebSocket keepalive ping received no pong within its timeout

=item * C<close_timeout> - The WebSocket peer did not answer a Close in time

=item * C<close_incomplete> - The peer sent a Close but the transport or HTTP/2 stream did not finish closing in time

=item * C<write_timeout> - Response write timed out

=item * C<write_error> - Socket write failed (EPIPE, ECONNRESET)

=item * C<read_error> - Socket read failed

=item * C<protocol_error> - HTTP parse error, invalid request

=item * C<server_shutdown> - Server shutting down gracefully

=item * C<server_error> - Unhandled server-side error aborted the request, or
the application left its response incomplete

=item * C<app_abort> - The application called L</abort> on this scope

=item * C<body_too_large> - Request body exceeded limit

=item * C<queue_overflow> - A bounded server queue overflowed; connection dropped

=back

See L<PAGI::Spec::Www/"Standard Disconnect Reasons"> for the authoritative list.

=cut

sub disconnect_reason {
    my $self = shift;
    return $self->{_reason};
}

=head2 disconnect_detail

    my $detail = $conn->disconnect_detail;   # String or undef

Free-text diagnostic for an abnormal end, or C<undef>. Diagnostic only: never
on the wire, never a branching key. See L<PAGI::Spec::Www/"Connection Object
Interface">.

=cut

sub disconnect_detail {
    my $self = shift;
    return $self->{_detail};
}

=head2 close_code

    my $code = $conn->close_code;   # e.g. 1000, 1005, 1006, or undef

On a C<websocket> scope, the B<peer's> WebSocket Close-frame code as an
integer, or C<undef> before a Close has been observed. It reports what the
peer sent, never the code the server itself sent: a server-initiated protocol
close (for example C<1011> for an abandoned socket, or C<1002> for a protocol
error) where the peer never replies leaves this at C<1006>, not the server's
code. Per RFC 6455 section 7.1.5 it is C<1005> when the handshake completed but
the peer's Close carried no code, and C<1006> when the transport ended with no
Close frame at all. On C<http> and C<sse> scopes it is always C<undef>.

Like every terminal fact it is populated before C<on_complete>/C<on_disconnect>
and C<on_end> fire, so the first callback sees the final value. A
C<websocket.disconnect> event can report a code the server sent for a
protocol error. This accessor records what the peer sent.
See L<PAGI::Spec::Www/"Connection State">.

=cut

sub close_code { return $_[0]->{_close_code} }

=head2 close_reason

    my $reason = $conn->close_reason;   # peer's reason text, or undef

On a C<websocket> scope, the B<peer's> WebSocket Close-frame reason text,
decoded from the UTF-8 the frame carries (a character string, as in
C<websocket.disconnect>), or C<undef> when the peer sent no reason, sent no code (C<close_code> C<1005>), or
sent no Close at all (C<close_code> C<1006>). Like L</close_code> it reflects
the peer's Close only and is C<undef> on C<http> and C<sse> scopes. Populated
before the terminal callbacks fire. See L<PAGI::Spec::Www/"Connection State">.

=cut

sub close_reason { return $_[0]->{_close_reason} }

# Server-internal: record the peer's WebSocket Close code and reason text for
# close_code()/close_reason(). Called at a websocket terminal site BEFORE the
# _mark_* transition, so the first callback sees the final value (Www.pod
# "State Transition Order"). The caller derives the code (the peer's code, 1005
# for a codeless Close, or 1006 for no Close) and passes undef for a reason it
# did not carry. Set only while still connected: once the scope is terminal the
# record is final and a later call (a stale abnormal-end fallback, an abort) is
# a no-op, so a peer Close already recorded is never clobbered.
sub _set_ws_close {
    my ($self, $code, $reason) = @_;
    return unless $self->{_connected};
    $self->{_close_code}   = $code;
    $self->{_close_reason} = $reason;
    return;
}

# Server-internal: deliver a terminal signal -- resolve the terminal Futures and
# invoke the registered callbacks. Per L<PAGI::Spec::Www/"Callback invocation
# context"> the callback families (on_disconnect, on_complete, on_end) are
# delivered on the event loop, never synchronously inside an application's call
# into $send or $receive, so the delivery step runs on a later loop turn via the
# loop reachable through the connection (the same loop lookup disconnect_future
# uses). When no loop is reachable (a unit-test ConnectionState with no
# connection), it runs synchronously, mirroring the disconnect_future fallback,
# so pure unit tests are unaffected. The terminal facts are set by the caller
# BEFORE this is scheduled, so they are immediate: a synchronous check right
# after the terminal transition is race-free. The scheduled closure holds a
# strong reference to $self, so delivery still happens even if the transport is
# torn down first ("deferral changes when, never whether").
#
# $sync forces synchronous delivery for the server-driven teardown path (a
# graceful shutdown's drain and its timeout force-close): those marks run from
# the server's own stack, never inside an application's $send/$receive, and the
# loop stops right after them, so a deferred loop->later would never run. The
# app path leaves $sync false and keeps deferring -- including a mark triggered
# by an app that is actively sending during shutdown.
sub _deliver_terminal {
    my ($self, $code, $sync) = @_;

    my $conn = $self->{_connection};
    my $loop = $conn && $conn->{server} ? $conn->{server}->loop : undef;

    if ($loop && !$sync) {
        $loop->later($code);
    } else {
        $code->();
    }
    return;
}

=head2 disconnect_future

    my $future = $conn->disconnect_future;  # always a Future
    my $reason = await $future;

Returns a fresh Future that resolves with the scope's reason on an
abnormal end. After an abnormal end a new observer is already resolved.
After a clean end this Future stays pending forever. To observe both
outcomes use L</end_future>.

Each call returns an independent observer. Cancelling one releases its
registration without disturbing the other observers.

=cut

sub disconnect_future { $_[0]->_observer('disconnect_future') }

=head2 end_future

    my $future = $conn->end_future;  # always a Future
    my $reason = await $future;      # reason token on abnormal end, undef on clean

Resolves with the reason on an abnormal end and C<undef> on a clean end.
It succeeds in both cases, even when a pending read or write fails.
The server delivers clean completion callbacks before resolving the
observer. If those callbacks are still queued, the observer waits for them.

Each call returns an independent observer. Keep one signal outside a loop.
Cancelling it retires just that observer. A handler responsible for
finishing the response must not wait for its own completion.

=cut

sub end_future { $_[0]->_observer('end_future') }

# Keep even an observer whose caller only attached an on_done callback.
# An explicit cancel releases its slot without leaving a callback behind.
sub _observer {
    my ($self, $name) = @_;
    my $conn = $self->{_connection};
    my $loop = $conn && $conn->{server} ? $conn->{server}->loop : undef;
    require Future;
    my $future = $loop ? $loop->new_future : Future->new;
    return $future if $self->{_completed} && $name eq 'disconnect_future';
    # A receive can already have returned the disconnect event. A new
    # observer then sees the reason immediately. Clean completion still
    # delivers its callbacks before resuming the application.
    return $future->done($self->{_reason})
        unless $self->{_connected} || ($self->{_completed} && $self->{_notifications_pending});

    my $id = ++$self->{_serial};
    $self->{$name}{$id} = $future;
    weaken(my $pending = $self->{$name});
    $future->on_cancel(sub { delete $pending->{$id} if $pending });
    return $future;
}

sub _notify_observers {
    my ($self, $name) = @_;
    my $pending = delete $self->{$name} or return;
    for my $id (sort { $a <=> $b } keys %$pending) {
        my $future = delete $pending->{$id} or next;
        next if $future->is_ready;
        local $@;
        next if eval { $future->done($self->{_reason}); 1 };
        my $text = PAGI::Server::_Diagnostic::text($@);
        my ($line) = split /\n/, $text, 2;
        $self->_log(error => "$name callback error: " . ($line // ''));
    }
}

=head2 Callback registrations

You can ignore the return value of C<on_disconnect>, C<on_complete> and
C<on_end>. Save it if you might stop listening before the scope ends.

    my $registration = $conn->on_disconnect(sub { record_interrupted_upload() });

    # Once the upload finishes, a later disconnect concerns the response.
    $registration->remove;

C<remove> withdraws just this registration, even if delivery is queued.
It is synchronous and safe to repeat. After the scope ends, a matching
callback runs immediately and any new registration is inert.

=head2 on_disconnect

    $conn->on_disconnect(sub {
        my ($reason, $detail) = @_;
        record_disconnect($reason);
    });

Registers a callback for an abnormal end. To count interrupted uploads,
also track whether the reader received the final request event. A client
can leave after sending the entire body.

=over 4

=item * May be called multiple times to register multiple callbacks

=item * Callbacks are invoked in registration order

=item * Callbacks receive the disconnect reason as the first argument and
the disconnect detail (see L</disconnect_detail>, may be C<undef>) as the
second

=item * If registered after disconnect already occurred, callback is
invoked immediately with the reason and detail

=item * One callback's failure does not prevent other callbacks from
being invoked

=back

=cut

sub on_disconnect { $_[0]->_register(on_disconnect => $_[1]) }

=head2 on_complete

    $conn->on_complete(sub {
        # request finished cleanly
    });

Registers a callback for a clean end. Exactly one of L</on_disconnect>
and C<on_complete> applies to each scope. An independent application
error after a completed response leaves that completion intact.

=over 4

=item * May be called multiple times to register multiple callbacks

=item * Callbacks are invoked in registration order, with no arguments

=item * If registered after the request already completed, the callback is
invoked immediately

=item * If the request ended in an abnormal disconnect, the callback never fires

=item * One callback's failure does not prevent other callbacks from being
invoked

=back

=cut

sub on_complete { $_[0]->_register(on_complete => $_[1]) }

=head2 on_end

    $conn->on_end(sub {
        my ($reason, $detail) = @_;
        $subscription->stop;   # wake its reader
    });

Registers a callback that runs once on either kind of end. It can run
while application work still uses a resource. Use it to signal a reader
that can safely stop. Await cleanup in the handler.

=over 4

=item * May be called multiple times to register multiple callbacks

=item * Callbacks are invoked in registration order

=item * Callbacks receive C<($reason, $detail)>: on an abnormal end C<$reason>
is the L</disconnect_reason> token and C<$detail> is the L</disconnect_detail>;
on a clean end both are C<undef>. The full terminal record (including a
WebSocket's L</close_code>/L</close_reason>) is read from the object.

=item * If registered after the scope already ended, the callback is invoked
immediately with the recorded reason and detail

=item * One callback's failure does not prevent other callbacks from being
invoked

=back

=cut

sub on_end { $_[0]->_register(on_end => $_[1]) }

sub _outcome { $_[0]{_completed} ? 'on_complete' : 'on_disconnect' }

sub _register {
    my ($self, $event, $cb) = @_;
    if ($self->{_connected}) {
        return PAGI::Server::_Registration->new($self->{$event} //= {}, ++$self->{_serial}, $cb);
    }

    $self->_invoke($event, $cb) if $event eq 'on_end' || $event eq $self->_outcome;
    return PAGI::Server::_Registration->new;
}

sub _notify_callbacks {
    my ($self) = @_;
    for my $event ($self->_outcome, 'on_end') {
        my $callbacks = $self->{$event} or next;
        for my $id (sort { $a <=> $b } keys %$callbacks) {
            # A previous callback may have removed this one.
            my $cb = delete $callbacks->{$id} or next;
            $self->_invoke($event, $cb);
        }
    }
    delete @$self{qw(on_complete on_disconnect on_end)};
}

sub _invoke {
    my ($self, $event, $cb) = @_;
    my @args = $event eq 'on_complete' ? () : @{$self}{qw(_reason _detail)};
    local $@;
    return if eval { $cb->(@args); 1 };
    my $text = PAGI::Server::_Diagnostic::text($@);
    $self->_log(error => "$event callback error: $text");
}

=head2 _mark_disconnected

    $conn->_mark_disconnected($reason, $detail);

B<Internal method> - Called by the server when disconnect is detected.

Updates the connection state and invokes all registered callbacks.
Applications should not call this method directly.

State transitions occur in this order:

=over 4

=item 1. C<is_connected()> returns false

=item 2. C<disconnect_reason()> returns the reason string

=item 3. C<disconnect_future()> and C<end_future()> resolve with the reason
(each if it was created)

=item 4. C<on_disconnect> and C<on_end> callbacks are invoked in registration
order

=back

Steps 1-2 (the facts) happen synchronously at the transition; steps 3-4 (the
Future resolution and callback invocation) are delivered on the event loop, not
synchronously within the application's call into C<$send>/C<$receive>. The
optional fourth argument (a "deliver synchronously" flag) is set only on the
server-driven teardown path -- a graceful shutdown's drain and its timeout
force-close -- where the mark runs from the server's own stack, not inside an
application's C<$send>/C<$receive>, and the loop stops right after; there,
steps 3-4 run synchronously so the shutdown never drops them. See
the C<_deliver_terminal> helper and L<PAGI::Spec::Www/"Callback invocation context">.

=cut

sub _mark_disconnected {
    my ($self, $reason, $detail, $sync) = @_;

    # Already terminal - no-op (idempotent)
    return unless $self->{_connected};

    # 1. Update state (the synchronous facts, immediate at the transition).
    $self->{_connected} = 0;
    $self->{_reason} = $reason // 'unknown';
    $self->{_detail} = $detail;

    # No abnormal-end observers: release unused hooks without scheduling an
    # empty delivery. Late observers read the terminal facts above.
    unless (($self->{on_disconnect} && %{$self->{on_disconnect}})
            || ($self->{on_end} && %{$self->{on_end}})
            || $self->{disconnect_future} || $self->{end_future}) {
        delete $self->{on_complete};
        $self->{_on_abort} = undef;
        return;
    }

    # 2. Deliver the signal on the event loop, never synchronously inside the
    # application's call into $send/$receive (Www.pod "Callback invocation
    # context"). A callback registered AFTER this transition still fires
    # immediately in its own registering call (the spec's one exception); it is
    # handled by on_disconnect/on_end, not by these lists.
    $self->_deliver_terminal(sub {
        $self->_notify_observers('disconnect_future');
        $self->_notify_observers('end_future');

        $self->_notify_callbacks;
        $self->{_on_abort} = undef;
    }, $sync);
}

=head2 _mark_complete

    $conn->_mark_complete;

B<Internal method> - Called by the server when the scope ends cleanly.
Applications should not call this method directly.

Transitions to the C<completed> terminal state and invokes C<on_complete>
callbacks in registration order. It also fires C<on_end> and resolves
C<end_future()> -- the all-outcome terminal observer -- with C<(undef, undef)>
and C<undef> respectively, since a clean end carries no reason. Unlike
L</_mark_disconnected>, it leaves C<disconnect_reason()> as C<undef> and does
B<not> resolve C<disconnect_future()> or fire C<on_disconnect> callbacks -- a
clean completion is not a disconnect.

The C<completed> fact (C<response_complete()> true) is set synchronously at the
transition; the C<on_complete>/C<on_end> invocation and C<end_future()>
resolution are delivered on the event loop, not synchronously within the
application's terminal C<$send>. See the C<_deliver_terminal> helper and
L<PAGI::Spec::Www/"Callback invocation context">.

Idempotent, and a no-op once the connection has already reached a terminal
state (so a stray completion after an abnormal disconnect is ignored).

=cut

sub _mark_complete {
    my ($self) = @_;

    # Already terminal (disconnected or completed) - no-op (idempotent).
    return unless $self->{_connected};

    # Mark the completed terminal state (the synchronous facts, immediate at the
    # transition: response_complete() is true before any delivery). Reason stays
    # undef; the disconnect Future is deliberately left pending (completion is
    # not a disconnect).
    $self->{_connected} = 0;
    $self->{_completed}    = 1;
    delete $self->{disconnect_future};

    # No completion observers: release unused hooks without scheduling an
    # empty delivery. Late observers read the terminal facts above.
    unless (($self->{on_complete} && %{$self->{on_complete}})
            || ($self->{on_end} && %{$self->{on_end}})
            || $self->{end_future}) {
        delete $self->{on_disconnect};
        $self->{_on_abort}  = undef;
        return;
    }

    # Deliver the signal on the event loop, never synchronously inside the
    # application's terminal $send (Www.pod "Callback invocation context").
    $self->{_notifications_pending} = 1;
    $self->_deliver_terminal(sub {
        delete $self->{_notifications_pending};
        $self->_notify_callbacks;
        $self->_notify_observers('end_future');
        $self->{_on_abort} = undef;
    });
}

=head2 abort

    $conn->abort($detail);

Ends this scope's transport now (see L<PAGI::Spec::Www/"Connection Object
Interface">): marks the scope abnormal with token C<app_abort>, records
C<$detail> as C<disconnect_detail>, and asks the owning connection to tear
the transport down without waiting for an in-flight write. Synchronous; no
meaningful return value: it marks the scope, runs the teardown hook, and
returns at once. Its C<on_disconnect>/C<on_end> callbacks are delivered on the
event loop like every other terminal callback (Www.pod "Callback invocation
context"), never synchronously inside this call. A no-op once the scope has
reached either terminal state.

An interrupted send or HTTP/SSE receive fails with C<pagi.disconnected>
and first detail C<app_abort>. A WebSocket receive still returns a
disconnect event. Await any outstanding send before releasing its resources.

=cut

sub abort {
    my ($self, $detail) = @_;
    return unless $self->{_connected};

    my $hook = delete $self->{_on_abort};
    # State first, so the hook (and anything it resumes) observes app_abort.
    $self->_mark_disconnected('app_abort', $detail);
    $hook->($self, $detail) if $hook;
    return;
}

# The server is passed in rather than reached for through _connection, which is
# weakened and may already be gone by the time a callback throws.
sub _log {
    my ($self, $level, $msg) = @_;

    my $server = $self->{_server};
    return $server->_log($level, $msg, __PACKAGE__) if $server;

    warn "$msg\n";
    return;
}

1;

__END__

=head1 USAGE

For an HTTP upload or POST to an SSE route, await each receive until
C<http.request> or C<sse.request> has C<more> false or absent. Keep the
bytes on that event. A clean response can end the scope earlier. In that
case C<http.disconnect> or C<sse.disconnect> answers the receive without
a reason, but the reader still lacks a complete body.

For a private subscription that can wait indefinitely, arrange for its
reader to wake up. Here C<stop> wakes a pending read and C<consume>
awaits its sends. The subscription clears its waiting state before waking
a reader, which can resume immediately.

    my $registration = $conn->on_end(sub { $subscription->stop });
    my $ok = eval { await consume($subscription, $send); 1 };
    my $error = $@;
    $registration->remove;
    await $subscription->close;
    die $error unless $ok;

Here C<close> is assumed to succeed. For a subscription whose cleanup
can also fail, see L<PAGI::Cookbook/Pausing a producer you do not control>.

=head1 EXAMPLE: Basic Connection Check

    use v5.40;
    use Future::AsyncAwait;

    async sub handler ($scope, $receive, $send) {
        my $conn = $scope->{'pagi.connection'};
        return unless $conn->is_connected;

        my $result = await expensive_operation();
        await $send->({ type => 'http.response.start', status => 200, headers => [] });
        await $send->({ type => 'http.response.body', body => $result, more => 0 });
    }

=head1 EXAMPLE: Keeping a file open through a send

The handler owns a temporary file. A callback can record the outcome
while the handler is still generating the report or the server is still
reading the file. Keep the file in scope until that work finishes.

    use v5.40;
    use File::Temp;
    use Future::AsyncAwait;

    async sub download ($scope, $receive, $send) {
        my $conn = $scope->{'pagi.connection'};
        $conn->on_end(sub ($reason, $detail) {
            record_outcome($reason, $detail);
        });

        return unless $conn->is_connected;
        my $file = File::Temp->new;
        binmode $file;
        await write_report($file);
        seek($file, 0, 0) or die "Cannot rewind report: $!";
        await $send->({ type => 'http.response.start', status => 200, headers => [] });
        await $send->({ type => 'http.response.body', fh => $file });
    }

Here C<write_report> releases its reference when it finishes. The handler
holds the last reference to the C<File::Temp> object until it returns or
unwinds. The callback never closes a handle still in use.

=head1 SEE ALSO

L<PAGI::Spec::Www/"Connection State"> - The governing specification

L<PAGI::Server> - Reference server implementation

L<PAGI::Server::Connection> - Per-connection state machine (internal)

=cut
