package PAGI::Server::ConnectionState;

use strict;
use warnings;

our $VERSION = '0.003000';

use Scalar::Util qw(weaken blessed);

=encoding utf8

=head1 NAME

PAGI::Server::ConnectionState - Connection state tracking for HTTP requests

=head1 SYNOPSIS

    my $conn = $scope->{'pagi.connection'};

    # Synchronous, non-destructive check
    if ($conn->is_connected) {
        # Client still connected
    }

    # Get disconnect reason (undef while connected)
    my $reason = $conn->disconnect_reason;

    # Register a callback for an abnormal end (client gone, timeout, error)
    $conn->on_disconnect(sub {
        my ($reason, $detail) = @_;
        rollback();
    });

    # ...and its counterpart for a clean finish. Exactly one of the two fires.
    $conn->on_complete(sub {
        commit();
    });

    # Await abnormal disconnect. Always a Future: it resolves on an
    # abnormal end, and stays pending forever after a clean completion
    # (use on_complete to observe that case instead).
    my $reason = await $conn->disconnect_future;

=head1 DESCRIPTION

PAGI::Server::ConnectionState provides a mechanism for applications to detect
client disconnection without consuming messages from the receive queue.

This addresses a fundamental limitation in the PAGI (and ASGI) model where
checking for disconnect via C<receive()> may inadvertently consume request
body data.

The C<disconnect_future()> method lazily creates a Future only when called,
avoiding allocation overhead for simple request/response handlers that don't
need async disconnect detection.

See the "Connection State" section in L<PAGI::Spec::Www> for the full
specification.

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

        # Lazy Future (only created if disconnect_future() called)
        _future => undef,

        # Callbacks registered via on_disconnect()
        _callbacks => [],

        # Callbacks registered via on_complete()
        _complete_callbacks => [],

        # Lazy all-outcome terminal Future (only created if end_future() called)
        _end_future => undef,

        # Callbacks registered via on_end()
        _end_callbacks => [],

        # cancel_on_end calls whose work is still pending, by increasing key; each
        # removes itself when it settles, so the scope holds only live calls.
        _until_end => {},
    }, $class;

    # Weaken to avoid circular reference: Connection -> ConnectionState -> Connection
    weaken($self->{_connection}) if $self->{_connection};

    return $self;
}

=head2 is_connected

    my $connected = $conn->is_connected;  # Boolean

Returns true if the connection is still open, false if disconnected.

This is a synchronous, non-destructive check that does not consume
messages from the receive queue.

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
Server-owned; read-only to applications.

=cut

sub response_started { return $_[0]->{_response_started} ? 1 : 0 }

# Server-internal: called from the send path when this scope's response starts:
# http.response.start, websocket.accept or sse.start.
sub _mark_response_started { $_[0]->{_response_started} = 1; return }

=head2 response_complete

    my $done = $conn->response_complete;   # 0 or 1

Returns true (C<1>) once this request has reached the clean C<completed>
terminal state, false (C<0>) while still active and false after an abnormal
end. Required by L<PAGI::Spec::Www/"Connection Object Interface"> (sub-spec 0.6).

=cut

sub response_complete { return $_[0]->{_completed} ? 1 : 0 }

=head2 disconnect_reason

    my $reason = $conn->disconnect_reason;  # String or undef

Returns the disconnect reason string, or C<undef> if still connected B<or if the
request completed normally> -- every reason below describes an abnormal end.

Standard reason strings:

=over 4

=item * C<client_closed> - Client initiated clean close (TCP FIN) mid-request

=item * C<client_timeout> - Client stopped responding (read timeout)

=item * C<idle_timeout> - Connection or stream idle too long, before a request arrived or mid-stream on a quiet WebSocket or SSE session

=item * C<keepalive_timeout> - Keep-alive connection idled out between requests, or a WebSocket keepalive ping received no pong within its timeout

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
and C<on_end> fire, so the first callback sees the final value. The same code
is also delivered in the C<websocket.disconnect> receive event; this accessor
lets a component that does not own the receive queue read it without consuming
it. See L<PAGI::Spec::Www/"Connection State">.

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

Returns a Future that resolves when the connection closes B<abnormally>
(client disconnect, transport error). On a clean completion the connection
closes but this Future is deliberately left pending — use C<on_complete> to
observe normal completion.

The Future is created lazily on first call, avoiding allocation overhead
for handlers that don't need async disconnect detection. Its behavior
depends on which of the three connection states is current at call time:

=over 4

=item * B<connected> — a fresh, pending Future is returned; it resolves
later if C<_mark_disconnected> occurs.

=item * B<disconnected (abnormal)> — a Future already resolved with the
disconnect reason is returned.

=item * B<completed (clean)> — a Future is returned and left pending
forever; the completion already happened and was not a disconnect, so
there is nothing for it to resolve with.

=back

The Future resolves with the disconnect reason string.

Each call returns a B<cancellation-isolated> observer of one private
master future (per the PAGI spec's Connection State section): cancelling
a returned Future — directly, or implicitly as the losing component of a
combinator such as C<< Future->wait_any >> — never disturbs the
connection's disconnect processing or a Future returned by another call.
Use this signal when you need to observe an abnormal end. A cancelled
observer can remain registered until the signal fires or the connection
is released. For repeated disposable waits, use L</cancel_on_end>.

=cut

sub disconnect_future {
    my $self = shift;

    unless ($self->{_future}) {
        # Create new Future (lazy)
        my $conn = $self->{_connection};
        my $loop = $conn && $conn->{server} ? $conn->{server}->loop : undef;

        if ($loop) {
            $self->{_future} = $loop->new_future;
        } else {
            # Fallback if no loop available (shouldn't happen in practice)
            require Future;
            $self->{_future} = Future->new;
        }

        # Resolve immediately only for an ABNORMAL end. After a clean completion
        # the connection is closed but this Future is deliberately left pending —
        # completion is not a disconnect (on_complete is the completion signal).
        if (!$self->{_connected} && !$self->{_completed}) {
            $self->{_future}->done($self->{_reason});
        }
    }

    # Cancellation-isolated observer per call (spec, Connection State):
    # cancelling a returned future — e.g. as a wait_any loser — must never
    # disturb the connection's signal or other consumers. The cached master
    # stays private; it alone is resolved at transition step 3.
    return $self->_observe_terminal($self->{_future}, 'disconnect_future');
}

=head2 end_future

    my $future = $conn->end_future;  # always a Future
    my $reason = await $future;      # reason token on abnormal end, undef on clean

Returns a Future that resolves when the scope reaches B<either> terminal
outcome: with the C<disconnect_reason> token on an abnormal end, and with
C<undef> on a clean completion. Termination is the event being observed, not a
failure of the observer, so this Future B<resolves> for both outcomes and never
fails. It is the all-outcome sibling of L</disconnect_future> (which resolves
only on an abnormal end), for a background producer or framework to observe a
scope's end while any active receive loop keeps using C<receive()>.

The Future is created lazily on first call. Its behavior depends on which of the
three connection states is current at call time:

=over 4

=item * B<connected> — a fresh, pending Future is returned; it resolves later
when the scope ends, either way.

=item * B<disconnected (abnormal)> — a Future already resolved with the
disconnect reason is returned.

=item * B<completed (clean)> — a Future already resolved with C<undef> is
returned.

=back

Each call returns a B<cancellation-isolated> observer of one private master
future, on the same terms as L</disconnect_future>: cancelling a returned
Future — directly, or implicitly as the losing component of a combinator such
as C<< Future->wait_any >> — never disturbs the connection's terminal
processing or a Future returned by another call. For a disposable read
or timer, use L</cancel_on_end>.

=cut

sub end_future {
    my $self = shift;

    unless ($self->{_end_future}) {
        # Create new Future (lazy), mirroring disconnect_future's loop lookup.
        my $conn = $self->{_connection};
        my $loop = $conn && $conn->{server} ? $conn->{server}->loop : undef;

        if ($loop) {
            $self->{_end_future} = $loop->new_future;
        } else {
            # Fallback if no loop available (shouldn't happen in practice)
            require Future;
            $self->{_end_future} = Future->new;
        }

        # Resolve immediately for BOTH terminal outcomes. Unlike disconnect_future,
        # a clean completion also resolves this Future — with undef, since _reason
        # stays undef on the clean path and carries the token on the abnormal one.
        if (!$self->{_connected}) {
            $self->{_end_future}->done($self->{_reason});
        }
    }

    # Cancellation-isolated observer per call (spec, Connection State): the
    # cached master stays private; it alone is resolved at transition step 3.
    return $self->_observe_terminal($self->{_end_future}, 'end_future');
}

# Both private signals only ever succeed. Isolate each public Future at
# delivery so a dying on_done cannot strand the next observer or an idle read.
sub _observe_terminal {
    my ($self, $signal, $name) = @_;
    my $observer = $signal->new;
    weaken(my $conn = $self);
    $signal->on_done(sub {
        return if $observer->is_ready;
        eval { $observer->done(@_); 1 }
            or $conn->_log(error => "$name callback error: " . _until_end_error($@));
    });
    return $observer;
}

=head2 cancel_on_end

    while ($conn->is_connected) {
        my $chunk = await $conn->cancel_on_end(sub { $source->next_chunk });
        last unless $conn->is_connected && defined $chunk;
        await $send->({ type => 'http.response.body', body => $chunk, more => 1 });
    }

Give the connection a factory for one disposable wait, such as a read or
timer. On an active scope it calls the factory once with no arguments.
The factory must return a Future owned by this caller. The distinct
Future returned by C<cancel_on_end> preserves the full result list or
failure, including a thrown exception. A non-Future or an independently
cancelled operation fails the call.

When end delivery finds the work pending, it cancels the work before
resuming the caller with an empty list. Work that settles before delivery
keeps its result even if the scope has ended. If the scope already ended,
the factory is skipped and the empty result is deferred one turn. If the
factory ends the scope, an already settled result survives and pending
work is cancelled with the same deferred empty result. Cancelling the
call cancels only its work. Settled calls release their registrations.

An empty result can also mean success. Check the connection separately
before sending or ending a response. Await sends, mandatory writes and
cleanup outside this call so their failures reach the application.
See L<PAGI::Spec::Www/"Connection Object Interface">.

=cut

my $UNTIL_END_NOT_A_FUTURE = "cancel_on_end's callback must return a Future, the work to stop when the scope ends (an async sub returns one)\n";
my $UNTIL_END_CANCELLED    = "the work given to cancel_on_end was cancelled while the scope was still open\n";

sub cancel_on_end {
    my ($self, $code) = @_;
    require Future;   # loaded lazily, as end_future does: PAGI::Server picks XS or PP first

    return $self->_until_end_later unless $self->{_connected};

    my $work;
    eval { $work = $code->(); 1 } or return Future->fail($@);
    return Future->fail($UNTIL_END_NOT_A_FUTURE)
        unless blessed($work) && $work->isa('Future');

    # Work already settled keeps its outcome, even when $code ended the scope.
    return _until_end_outcome($work) if $work->is_ready;

    # $code ended the scope and left the work pending: the end cancels it.
    unless ($self->{_connected}) {
        $self->_cancel_work($work);
        return $self->_until_end_later;
    }

    # A late callback (including one left behind by a dying hook) can
    # never take a newer call. Neither callback retains either Future.
    my $result = Future->new;
    my $id = ++$self->{_next_wait};
    $self->{_until_end}{$id} = { work => $work, result => $result };
    weaken(my $weak_self = $self);
    $work->on_ready(sub {
        return unless $weak_self;
        my $call = delete $weak_self->{_until_end}{$id} or return;
        _until_end_outcome($call->{work})->on_ready($call->{result});
    });
    $result->on_cancel(sub {
        return unless $weak_self;
        my $call = delete $weak_self->{_until_end}{$id} or return;
        $weak_self->_cancel_work($call->{work});
    });
    return $result;
}

sub _until_end_outcome {
    my ($work) = @_;
    return Future->fail($UNTIL_END_CANCELLED) if $work->is_cancelled;
    return Future->fail($work->failure)        if $work->is_failed;
    my @values = $work->get;
    return Future->done(@values);
}

# Resolves the cancelled calls, with no value. Application code on a call
# (an on_done) may die; the others must still resolve.
sub _until_end_resolve {
    my ($self, @results) = @_;
    for my $result (@results) {
        eval { $result->done; 1 }
            or $self->_log(error => "cancel_on_end callback error: " . _until_end_error($@));
    }
    return;
}

# An exception as one log sentence: its first line, without the newline.
sub _until_end_error {
    my ($error) = @_;
    my ($first) = split /\n/, ($error // '');
    return $first // '';
}

# A Future that resolves, with no value, on a later turn of the loop. The
# server is held directly: once the scope has ended (inside an on_end
# callback, say) the weakly held connection may already be gone.
sub _until_end_later {
    my ($self) = @_;
    my $conn   = $self->{_connection};
    my $server = $self->{_server} // ($conn ? $conn->{server} : undef);
    my $loop   = $server ? $server->loop : undef;
    return Future->done unless $loop;    # no event loop to defer to
    return $loop->later->then(sub { Future->done });
}

# A dying cancellation hook must not strand this call or other waiters.
sub _cancel_work {
    my ($self, $work) = @_;
    eval { $work->cancel; 1 }
        or $self->_log(error => "cancel_on_end work cancel error: " . _until_end_error($@));
    return;
}

# Takes every pending call, cancels its work, and returns the calls' Futures
# for the end delivery to resolve once the terminal callbacks have run.
sub _end_until_end_calls {
    my ($self) = @_;
    my @calls = values %{ $self->{_until_end} };
    $self->{_until_end} = {};
    $self->_cancel_work($_->{work}) for @calls;
    return map { $_->{result} } @calls;
}

=head2 on_disconnect

    $conn->on_disconnect(sub {
        my ($reason, $detail) = @_;
        # cleanup code
    });

Registers a callback to be invoked when disconnect occurs.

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

sub on_disconnect {
    my ($self, $cb) = @_;

    # Still in flight: register for later.
    if ($self->{_connected}) {
        push @{$self->{_callbacks}}, $cb;
        return;
    }

    # Terminal: only fire if the request ended abnormally, not on clean
    # completion (on_disconnect means "something went wrong").
    return if $self->{_completed};

    eval { $cb->($self->{_reason}, $self->{_detail}) };
    $self->_log(error => "on_disconnect callback error: $@") if $@;
}

=head2 on_complete

    $conn->on_complete(sub {
        # request finished cleanly
    });

Registers a callback invoked B<only when the request completes successfully>
(the response was fully delivered without the client disconnecting). It is the
counterpart to L</on_disconnect>: exactly one of the two fires for a given
request.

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

sub on_complete {
    my ($self, $cb) = @_;

    # Still in flight: register for later.
    if ($self->{_connected}) {
        push @{$self->{_complete_callbacks}}, $cb;
        return;
    }

    # Terminal: only fire on clean completion, not on abnormal disconnect.
    return unless $self->{_completed};

    eval { $cb->() };
    $self->_log(error => "on_complete callback error: $@") if $@;
}

=head2 on_end

    $conn->on_end(sub {
        my ($reason, $detail) = @_;
        release_subscription();   # runs on whichever ending occurred
    });

Registers a callback invoked once when the scope reaches its terminal outcome,
B<clean or abnormal>. Exactly one terminal outcome occurs for a scope, and
C<on_end> observes whichever it was, so a consumer that must act on either
ending -- subscription cleanup, a framework's close hook -- registers it instead
of both L</on_disconnect> and L</on_complete>.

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

sub on_end {
    my ($self, $cb) = @_;

    # Still in flight: register for later.
    if ($self->{_connected}) {
        push @{$self->{_end_callbacks}}, $cb;
        return;
    }

    # Terminal: fire for either outcome. _reason/_detail carry the abnormal
    # token/detail and are both undef on a clean end, so one path serves both.
    eval { $cb->($self->{_reason}, $self->{_detail}) };
    $self->_log(error => "on_end callback error: $@") if $@;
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
    unless (@{$self->{_callbacks}} || @{$self->{_end_callbacks}}
            || $self->{_future} || $self->{_end_future} || %{$self->{_until_end}}) {
        $self->{_complete_callbacks} = [];
        $self->{_on_abort} = undef;
        return;
    }

    # 2. Deliver the signal on the event loop, never synchronously inside the
    # application's call into $send/$receive (Www.pod "Callback invocation
    # context"). A callback registered AFTER this transition still fires
    # immediately in its own registering call (the spec's one exception); it is
    # handled by on_disconnect/on_end, not by these lists.
    $self->_deliver_terminal(sub {
        # Pending cancel_on_end work is cancelled before anyone resumes.
        my @until_end = $self->_end_until_end_calls;

        # Resolve futures if they exist (lazy - may not have been created).
        # end_future is the all-outcome sibling; on this path it carries the reason.
        if ($self->{_future} && !$self->{_future}->is_ready) {
            $self->{_future}->done($self->{_reason});
        }
        if ($self->{_end_future} && !$self->{_end_future}->is_ready) {
            $self->{_end_future}->done($self->{_reason});
        }

        # Invoke on_disconnect callbacks with (reason, detail).
        for my $cb (@{$self->{_callbacks}}) {
            eval { $cb->($self->{_reason}, $self->{_detail}) };
            $self->_log(error => "on_disconnect callback error: $@") if $@;
        }

        # Invoke on_end callbacks (the all-outcome observer) with (reason, detail).
        for my $cb (@{$self->{_end_callbacks}}) {
            eval { $cb->($self->{_reason}, $self->{_detail}) };
            $self->_log(error => "on_end callback error: $@") if $@;
        }

        # Release all families.
        $self->{_callbacks}          = [];
        $self->{_complete_callbacks} = [];
        $self->{_end_callbacks}      = [];
        $self->{_on_abort}           = undef;

        # The cancelled calls resolve, with no value.
        $self->_until_end_resolve(@until_end);
    }, $sync);
}

=head2 _mark_complete

    $conn->_mark_complete;

B<Internal method> - Called by the server when the request completes
successfully (the response was fully delivered). Applications should not call
this method directly.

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

    # No completion observers: release unused hooks without scheduling an
    # empty delivery. Late observers read the terminal facts above.
    unless (@{$self->{_complete_callbacks}} || @{$self->{_end_callbacks}}
            || $self->{_end_future} || %{$self->{_until_end}}) {
        $self->{_callbacks} = [];
        $self->{_on_abort}  = undef;
        return;
    }

    # Deliver the signal on the event loop, never synchronously inside the
    # application's terminal $send (Www.pod "Callback invocation context").
    $self->_deliver_terminal(sub {
        # Pending cancel_on_end work is cancelled before anyone resumes.
        my @until_end = $self->_end_until_end_calls;

        # Resolve end_future if it exists. _reason stays undef on the clean path,
        # so the all-outcome sibling resolves with undef here.
        if ($self->{_end_future} && !$self->{_end_future}->is_ready) {
            $self->{_end_future}->done($self->{_reason});
        }

        # Invoke completion callbacks (no reason argument).
        for my $cb (@{$self->{_complete_callbacks}}) {
            eval { $cb->() };
            $self->_log(error => "on_complete callback error: $@") if $@;
        }

        # Invoke on_end callbacks with (undef, undef) -- a clean end carries neither.
        for my $cb (@{$self->{_end_callbacks}}) {
            eval { $cb->($self->{_reason}, $self->{_detail}) };
            $self->_log(error => "on_end callback error: $@") if $@;
        }

        # Clear all lists to release references.
        $self->{_complete_callbacks} = [];
        $self->{_callbacks}          = [];
        $self->{_end_callbacks}      = [];
        $self->{_on_abort}           = undef;

        # The cancelled calls resolve, with no value.
        $self->_until_end_resolve(@until_end);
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

The server provides one instance per scope, in the scope under the
C<pagi.connection> key. It is present on every scope type -- C<http>,
C<websocket> and C<sse> -- on both HTTP/1.1 and HTTP/2; the protocol scopes
carry it in addition to their own disconnect events, and the two always agree:

    async sub app {
        my ($scope, $receive, $send) = @_;
        my $conn = $scope->{'pagi.connection'};

        $conn->is_connected;                   # synchronous, non-destructive
        $conn->disconnect_reason;              # undef until an abnormal end
        $conn->on_disconnect(sub { ... });     # abnormal end only
        $conn->on_complete(sub { ... });       # clean finish only
        ...
    }

When a read is useful only while the client is connected, give
L</cancel_on_end> a callback that starts the read and returns its Future.

    my $result = await $conn->cancel_on_end(sub {
        $source->next_item
    });
    return unless $conn->is_connected;

Each read releases its registration when it settles. Await sends and
required cleanup directly so their failures reach the application even
if the client leaves.

Frameworks layered above PAGI typically wrap this object in their own
request abstractions; this class is the raw per-request surface they
build on.

=head1 EXAMPLE: Basic Connection Check

    async sub handler {
        my ($scope, $receive, $send) = @_;
        my $conn = $scope->{'pagi.connection'};

        # Check before expensive work
        return unless $conn->is_connected;

        my $result = await expensive_operation();

        # Check again before responding
        return unless $conn->is_connected;

        await $send->({ type => 'http.response.start', status => 200, headers => [] });
        await $send->({ type => 'http.response.body', body => $result, more => 0 });
    }

=head1 EXAMPLE: Cleanup on Disconnect vs. Completion

    async sub handler {
        my ($scope, $receive, $send) = @_;
        my $conn = $scope->{'pagi.connection'};

        my $temp_file = create_temp_file();
        my $lock = acquire_lock();

        my $cleanup = sub { $temp_file->unlink; $lock->release };

        # Abnormal end: client vanished, or a timeout/error fired mid-request.
        $conn->on_disconnect(sub {
            my ($reason) = @_;
            $cleanup->();
            log_info("Client disconnected: $reason");
        });

        # Clean end: the response was fully delivered.
        $conn->on_complete(sub {
            $cleanup->();
            log_info("Delivered OK");
        });

        # Exactly one of the two callbacks runs, so cleanup happens once.
        my $result = await process_data($temp_file);
        await send_response($send, $result);
    }

=head1 SEE ALSO

L<PAGI::Spec::Www/"Connection State"> - The governing specification

L<PAGI::Server> - Reference server implementation

L<PAGI::Server::Connection> - Per-connection state machine (internal)

=cut
