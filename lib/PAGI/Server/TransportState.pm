package PAGI::Server::TransportState;

use strict;
use warnings;

our $VERSION = '0.003000';

use Scalar::Util qw(weaken);
use PAGI::Server::_Diagnostic ();
use PAGI::Server::_Registration ();

=head1 NAME

PAGI::Server::TransportState - Outbound flow-control introspection for a connection

=head1 SYNOPSIS

    # Built by the server from an outbound-buffer source (not by the app):
    my $transport = PAGI::Server::TransportState->new(
        measure   => sub { $conn->_get_write_buffer_size },
        high      => sub { $conn->{write_high_watermark} },
        low       => sub { $conn->{write_low_watermark} },
        arm_drain => sub { my $fire = shift; ... },  # only on a real drain
    );

    # Read by the application via the scope:
    my $transport = $scope->{'pagi.transport'};

    # Bytes queued for the client but not yet written to the network
    my $pending = $transport->buffered_amount;

    # The backpressure band (sends block at high, resume at low)
    my $ceiling = $transport->high_water_mark;
    my $floor   = $transport->low_water_mark;

=head1 DESCRIPTION

PAGI::Server::TransportState is the object placed in the C<pagi.transport> scope
key. It gives an application a synchronous, read-only view of B<outbound flow
control> -- how much data the server has queued for the client but not yet
written to the network -- so it can conflate, coalesce, shed load, or disconnect
a slow client instead of only blocking until the buffer drains. It is the
server-side analogue of the browser WebSocket API's C<bufferedAmount>.

The handle is source-agnostic: it measures the outbound buffer through coderefs
supplied by the server, never by reaching into a connection itself. That lets
the same hysteresis logic serve different transports -- under HTTP/1.1 the
source reads the shared TCP write buffer, while under HTTP/2 it reads a
per-stream send queue. All reads are live: each call invokes the source and
reports its current state. See the "Transport Flow Control" section in
L<PAGI::Spec::Www> for the full specification.

=head1 METHODS

=head2 new

    my $transport = PAGI::Server::TransportState->new(
        measure   => sub { ... },   # current buffered bytes
        high      => $bytes,        # high-water mark (value or coderef)
        low       => $bytes,        # low-water mark  (value or coderef)
        arm_drain => sub { my $fire = shift; ... },
        log       => sub { my ($level, $message) = @_; ... },
    );

Creates a transport-state handle. B<This is built by the server, not the
application> -- apps receive the finished handle via the C<pagi.transport> scope
key. The arguments describe the outbound buffer source:

=over 4

=item * C<measure> -- coderef returning the current buffered byte count.
C<undef>/missing is treated as C<0>.

=item * C<high> / C<low> -- the backpressure band. Each may be a plain value or
a coderef returning the current mark; C<undef> means unavailable.

=item * C<arm_drain> -- coderef invoked when the buffer crosses the high mark. It
receives a single C<$fire> callback and must invoke it exactly once when the
buffer next falls below the low mark, so C<on_drain> fires and the cycle re-arms.

=item * C<log> -- optional coderef called as C<< $log->($level, $message) >> to
report an exception raised by an C<on_high_water> or C<on_drain> callback, at
level C<error>. The message carries no trailing newline. Without it, the
handle falls back to C<warn>.

=back

=cut

sub new {
    my ($class, %args) = @_;

    my $self = bless {
        _measure   => $args{measure},     # coderef -> current buffered bytes
        _high      => $args{high},        # value or coderef -> high mark (undef ok)
        _low       => $args{low},         # value or coderef -> low mark  (undef ok)
        _arm_drain => $args{arm_drain},   # coderef: (fire) -> call fire once when below low
        _log       => $args{log},         # coderef: ($level, $message) -> server log

        # Backpressure callbacks + hysteresis state. _above_high is true once
        # the buffer has crossed the high mark and not yet drained below the low
        # mark, so on_high_water is edge-triggered (fires once per cycle).
        _above_high           => 0,
    }, $class;

    return $self;
}

# An HTTP/1 handle has a single source for all five operations. Retain
# it weakly instead of constructing five closures per request. HTTP/2
# streams and custom transports retain the callback-based constructor.
sub _new_h1 {
    my ($class, $connection) = @_;
    my $self = bless { _h1 => $connection, _above_high => 0 }, $class;
    weaken($self->{_h1});
    return $self;
}

=head2 buffered_amount

    my $pending = $transport->buffered_amount;

Returns the current buffered byte count, including payloads of sends
waiting their turn. On HTTP/2 it measures this stream's backlog. Bytes
already handed to the shared connection have left that queue. See
L<PAGI::Spec::Www/"Sends Are Sequential">.

The count can fall to zero when the connection goes away. To learn
whether a write succeeded, await its send Future. Neither the count
nor a successful send tells you what the client received.

=cut

sub buffered_amount {
    my $self = shift;
    return $self->{_h1}->_buffered_amount if $self->{_h1};
    my $measure = $self->{_measure};
    return 0 unless $measure;
    return $measure->() // 0;
}

=head2 high_water_mark

    my $ceiling = $transport->high_water_mark;

Returns the threshold at which the server applies backpressure, or
C<undef> if unavailable. A send waiting for the buffer to drain can
fail with C<pagi.disconnected> if the scope ends abnormally.

=cut

sub high_water_mark {
    my $self = shift;
    return $self->{_h1}{write_high_watermark} if $self->{_h1};
    my $high = $self->{_high};
    return ref $high eq 'CODE' ? $high->() : $high;
}

=head2 low_water_mark

    my $floor = $transport->low_water_mark;

Returns the buffered-byte threshold the buffer must fall back to before the
server releases backpressure (the drain point), or C<undef> if unavailable.

=cut

sub low_water_mark {
    my $self = shift;
    return $self->{_h1}{write_low_watermark} if $self->{_h1};
    my $low = $self->{_low};
    return ref $low eq 'CODE' ? $low->() : $low;
}

=head2 Callback registrations

C<on_high_water> and C<on_drain> each return a registration. Ignore
both return values for a source that lasts for the whole stream. If you
switch feeds, remove both callbacks before releasing the old feed.
The server detaches both sets of callbacks when it retires the transport.
An already armed drain can still deliver its final low-water crossing.
Dropping a pending drain on disconnect releases its listeners silently.
Registrations made on a retired handle are inert.

    my $high  = $transport->on_high_water(sub { $feed->pause });
    my $drain = $transport->on_drain(sub { $feed->resume });

    # Later, before switching feeds
    $high->remove;
    $drain->remove;

C<remove> is synchronous and safe to repeat. It prevents future calls
to this registration, even during delivery. It leaves a running callback
alone and does not pause or resume the source.

=head2 on_high_water

    $transport->on_high_water(sub { $source->pause });

Registers a callback invoked when L</buffered_amount> reaches or exceeds
L</high_water_mark> (backpressure engaged). Edge-triggered: it fires once when
it crosses up, and not again until it has drained below the low mark and
crossed up again. If the buffer is already at or above the mark when
the callback is registered, it is invoked immediately. Callbacks run in
registration order with no arguments. See L</Callback registrations>.

=cut

sub on_high_water {
    my ($self, $cb) = @_;
    return PAGI::Server::_Registration->new() if $self->{_retired};
    my $registration = PAGI::Server::_Registration->new(
        $self->{_high_water_callbacks} //= {}, ++$self->{_serial}, $cb,
    );

    if ($self->{_above_high}) {
        # Already in the high state: this late registrant fires now.
        $self->_invoke($cb);
    }
    else {
        # May already be above the mark but not yet detected (no send since).
        $self->_check_watermarks;
    }

    return $registration;
}

=head2 on_drain

    $transport->on_drain(sub { $source->resume });

Registers a callback invoked when L</buffered_amount> -- sends still waiting
their turn included -- falls back below L</low_water_mark> after having reached
the high mark (backpressure released). It is not invoked merely because it is
below the low mark when registered -- only on an actual high-then-low
transition. Callbacks run in registration order with no arguments.
See L</Callback registrations>.

Teardown alone never fires C<on_drain>. If a paused feed can wait
indefinitely, use C<on_end> on the scope's L<PAGI::Server::ConnectionState>
to wake that subscription. Await any outstanding send and the subscription's
cleanup in the handler.

=cut

sub on_drain {
    my ($self, $cb) = @_;
    return PAGI::Server::_Registration->new() if $self->{_retired};
    return PAGI::Server::_Registration->new(
        $self->{_drain_callbacks} //= {}, ++$self->{_serial}, $cb,
    );
}

=head2 _check_watermarks

    $transport->_check_watermarks;

B<Internal method> - Called by the server after an application send. Detects a
high-water crossing and fires C<on_high_water>, then arms drain detection (via
the source's C<arm_drain> coderef) so C<on_drain> fires once the buffer falls
below the low mark. Edge-triggered and idempotent while above.

=cut

# A callback can capture the scope that owns this handle. Detach both
# registries before releasing captures, including during reentrant teardown.
sub _retire_callbacks {
    my ($self) = @_;
    # Registries are allocated lazily. Absence alone cannot signal retirement.
    $self->{_retired} = 1;
    return unless $self->{_serial};
    my ($high, $drain) = delete @$self{qw(_high_water_callbacks _drain_callbacks)};
    # _fire may still have a reference to the registry being delivered.
    %$high = () if $high;
    # An outstanding drain owns its registry until delivery or cancellation.
    %$drain = () if $drain && !$self->{_above_high};
}

sub _check_watermarks {
    my ($self) = @_;

    return if $self->{_retired};
    return if $self->{_above_high};     # already armed; waiting for drain

    my $high = $self->high_water_mark;
    return unless defined $high;
    return unless $self->buffered_amount >= $high;

    $self->{_above_high} = 1;
    $self->_fire($self->{_high_water_callbacks});

    # Arm drain detection through the source: when the buffer falls below the
    # low mark, fire on_drain and re-arm the cycle.
    return if $self->{_retired};  # a high-water listener can retire us
    return unless $self->{_h1} || $self->{_arm_drain};
    # A pending drain owns its listeners until delivery or cancellation.
    my $drain = $self->{_drain_callbacks} //= {};
    my $fire = sub {
        $self->{_above_high} = 0;
        $self->_fire($drain);
    };
    if ($self->{_h1}) { $self->{_h1}->_arm_h1_drain($fire) }
    else { $self->{_arm_drain}->($fire) }

    return;
}

# Keep active listeners for later cycles. Look up each one at its turn
# so removal during delivery takes effect immediately.
sub _fire {
    my ($self, $callbacks) = @_;
    return unless $callbacks;
    for my $id (sort { $a <=> $b } keys %$callbacks) {
        my $cb = $callbacks->{$id} or next;
        $self->_invoke($cb);
    }
}

sub _invoke {
    my ($self, $cb) = @_;
    local $@;
    return if eval { $cb->(); 1 };
    my $text = PAGI::Server::_Diagnostic::text($@);
    chomp $text;
    $self->_log(error => "transport callback error: $text");
}

# Report through the log the server injected; a handle built without one
# still reports rather than vanishing.
sub _log {
    my ($self, $level, $msg) = @_;

    return $self->{_h1}->_log($level, $msg, 'PAGI::Server::TransportState') if $self->{_h1};
    my $log = $self->{_log};
    return $log->($level, $msg) if $log;

    warn "$msg\n";
    return;
}

1;

__END__

=head1 SEE ALSO

L<PAGI::Spec::Www> - "Transport Flow Control" specification

L<PAGI::Server::ConnectionState> - Observe the end of this scope

L<PAGI::Server::Connection> - Per-connection state machine (internal)

=cut
