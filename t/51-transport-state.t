#!/usr/bin/env perl

# =============================================================================
# Test: PAGI::Server::TransportState
#
# The server-provided pagi.transport handle for outbound flow-control
# introspection: buffered_amount (bytes queued but not yet on the wire) and the
# high/low water marks. The handle measures via server-supplied source coderefs
# (measure/high/low/arm_drain) rather than reaching into a connection directly.
# =============================================================================

use strict;
use warnings;
use FindBin;
use lib "$FindBin::Bin/lib";
use PAGITest::Diagnostic ();
use Test2::V0;
use Scalar::Util qw(weaken);
use Future;

require PAGI::Server::TransportState;

# A source drives the handle: $buf is the current buffered byte count, and
# arm_drain parks the drain-fire callback so the test can release it later via
# _drain (the analogue of the buffer falling below the low mark).
my $buf = 0;
my @drain_fires;

sub mk_ts {
    my %o = @_;
    $buf = $o{buf} // 0;
    @drain_fires = ();
    return PAGI::Server::TransportState->new(
        measure   => sub { $buf },
        high      => ($o{high} // 65536),
        low       => ($o{low}  // 16384),
        arm_drain => sub { push @drain_fires, shift },
        (exists $o{log} ? (log => $o{log}) : ()),
    );
}

# Simulate the buffer draining below the low mark: zero it and fire the armed
# drain callbacks.
sub _drain {
    $buf = 0;
    (shift @drain_fires)->() while @drain_fires;
}

subtest 'buffered_amount reflects the source measure (live)' => sub {
    my $t = mk_ts(buf => 0);

    is($t->buffered_amount, 0, 'zero when drained');

    $buf = 4096;
    is($t->buffered_amount, 4096, 'reflects queued bytes on a live re-read');
};

subtest 'watermarks expose the backpressure band' => sub {
    my $t = mk_ts(high => 65536, low => 16384);

    is($t->high_water_mark, 65536, 'high_water_mark');
    is($t->low_water_mark,  16384, 'low_water_mark');
};

subtest 'graceful when the source reports nothing' => sub {
    my $t = PAGI::Server::TransportState->new(
        measure   => sub { undef },
        high      => undef,
        low       => undef,
        arm_drain => sub { },
    );

    is($t->buffered_amount, 0,     'buffered_amount is 0 when measure returns undef');
    is($t->high_water_mark, undef, 'high_water_mark undef without a source value');
    is($t->low_water_mark,  undef, 'low_water_mark undef without a source value');
};

subtest 'graceful with no source at all' => sub {
    my $t = PAGI::Server::TransportState->new;

    is($t->buffered_amount, 0,     'buffered_amount is 0 without a measure source');
    is($t->high_water_mark, undef, 'high_water_mark undef without a source');
    is($t->low_water_mark,  undef, 'low_water_mark undef without a source');
};

# =============================================================================
# Backpressure callbacks (on_high_water / on_drain) - hysteresis
# =============================================================================

subtest 'a replacement feed takes over while the buffer is high' => sub {
    my $t = mk_ts(high => 100, low => 20, buf => 150);
    my @seen;
    my $high = $t->on_high_water(sub { push @seen, 'pause A' });
    my $drain = $t->on_drain(sub { push @seen, 'resume A' });
    ok $high->can('remove'), 'on_high_water returns a registration';
    ok $drain->can('remove'), 'on_drain returns a registration';
    $high->remove;
    $drain->remove;
    $drain->remove;

    $t->on_high_water(sub { push @seen, 'pause B' });
    $t->on_drain(sub { push @seen, 'resume B' });
    is \@seen, ['pause A', 'pause B'], 'replacement pauses immediately';
    _drain();
    $buf = 150;
    $t->_check_watermarks;
    _drain();
    is \@seen, ['pause A', 'pause B', 'resume B', 'pause B', 'resume B'],
        'only the active feed sees future transitions';
};

subtest 'a watermark listener can withdraw another before its turn' => sub {
    my $t = mk_ts(high => 100, low => 20);
    my (@seen, $high, $drain);
    $t->on_high_water(sub { $high->remove });
    $t->on_drain(sub { $drain->remove });
    my $cb = sub { push @seen, 'active' };
    $high = $t->on_high_water($cb);
    $drain = $t->on_drain($cb);
    $t->on_high_water($cb);
    $t->on_drain($cb);
    $buf = 150;
    $t->_check_watermarks;
    _drain();
    is \@seen, [qw(active active)], 'removal selects a registration, even when the coderef is reused';
};

subtest 'retiring watermarks releases captures without retaining the transport' => sub {
    my $t = mk_ts();
    my ($weak_source, $weak_transport, @registrations);
    {
        my $source = {};
        weaken($weak_source = $source);
        push @registrations, $t->on_high_water(sub { $source->{pause}++ }),
                             $t->on_drain(sub { $source->{resume}++ });
    }
    ok defined($weak_source), 'callbacks hold the source';
    $_->remove for @registrations;
    ok !defined($weak_source), 'removed callbacks release the source immediately';
    my $active = $t->on_drain(sub {});
    weaken($weak_transport = $t);
    undef $t;
    ok !defined($weak_transport), 'a live registration does not keep the transport alive';
    $active->remove;
};

subtest 'on_high_water fires once on crossing; on_drain after high->low' => sub {
    my $t = mk_ts(high => 100, low => 20, buf => 0);

    my ($high, $drain) = (0, 0);
    $t->on_high_water(sub { $high++ });
    $t->on_drain(sub { $drain++ });

    # Below the mark: nothing fires.
    $t->_check_watermarks;
    is([$high, $drain], [0, 0], 'nothing while below high mark');

    # Cross above the high mark.
    $buf = 150;
    $t->_check_watermarks;
    is([$high, $drain], [1, 0], 'on_high_water fired once on crossing');

    # Still above: edge-triggered, must not re-fire.
    $t->_check_watermarks;
    is([$high, $drain], [1, 0], 'on_high_water does not re-fire while above');

    # Drain below the low mark.
    _drain();
    is([$high, $drain], [1, 1], 'on_drain fired once after high->low');

    # Re-arms: crossing high again fires on_high_water again.
    $buf = 150;
    $t->_check_watermarks;
    is([$high, $drain], [2, 1], 'cycle re-arms');
};

subtest 'on_high_water registered while already above fires immediately' => sub {
    my $t = mk_ts(high => 100, low => 20, buf => 150);

    my $fired = 0;
    $t->on_high_water(sub { $fired++ });
    is($fired, 1, 'late registrant fires immediately when already above');
};

subtest 'on_drain does not fire on registration while below low' => sub {
    my $t = mk_ts(high => 100, low => 20, buf => 0);

    my $fired = 0;
    $t->on_drain(sub { $fired++ });
    is($fired, 0, 'on_drain only fires on an actual high->low transition');
};

subtest 'multiple callbacks fire in registration order' => sub {
    my $t = mk_ts(high => 100, low => 20, buf => 0);

    my @order;
    $t->on_high_water(sub { push @order, 'a' });
    $t->on_high_water(sub { push @order, 'b' });

    $buf = 150;
    $t->_check_watermarks;
    is(\@order, ['a', 'b'], 'high-water callbacks in registration order');
};

subtest 'a callback error does not break the others' => sub {
    my $t = mk_ts(high => 100, low => 20, buf => 0);

    my $second = 0;
    $t->on_high_water(sub { die "boom" });
    $t->on_high_water(sub { $second++ });

    my @warnings;
    local $SIG{__WARN__} = sub { push @warnings, @_ };

    $buf = 150;
    $t->_check_watermarks;

    is($second, 1, 'second callback still ran');
    like($warnings[0], qr/callback error/, 'warning emitted');
    like($warnings[0], qr/[^\n]\n\z/, 'with exactly one trailing newline');
};

subtest 'a callback error goes to the injected log at error' => sub {
    my @events;
    my $t = mk_ts(high => 100, low => 20, buf => 0,
                  log => sub { push @events, [@_] });

    my $second = 0;
    $t->on_high_water(sub { die "boom" });
    $t->on_high_water(sub { $second++ });

    my @warnings;
    local $SIG{__WARN__} = sub { push @warnings, @_ };

    $buf = 150;
    $t->_check_watermarks;

    is($second, 1, 'second callback still ran');
    is(scalar @events, 1, 'one event logged');
    is($events[0][0], 'error', 'at error, like the other callback errors');
    like($events[0][1], qr/\Atransport callback error: boom at /, 'naming the failure');
    unlike($events[0][1], qr/\n\z/, 'with no trailing newline');
    is(\@warnings, [], 'nothing went to warn');
};

subtest 'watermarks rearm after an unprintable listener error' => sub {
    for my $injected (0, 1) {
        my (@log, @warnings, @events);
        local $SIG{__WARN__} = sub { push @warnings, @_ };
        my $t = mk_ts(high => 100, low => 20,
            log => $injected ? sub { push @log, [@_] } : undef);
        $t->on_high_water(sub { die Local::Broken->new });
        $t->on_high_water(sub { push @events, 'pause' });
        $t->on_drain(sub { push @events, 'resume' });
        for (1..2) {
            $buf = 150;
            $t->_check_watermarks;
            _drain();
        }
        is(\@events, [qw(pause resume pause resume)]);
        my $message = 'transport callback error: [unprintable Local::Broken]';
        is(\@log, $injected ? [(['error', $message]) x 2] : []);
        is(\@warnings, $injected ? [] : [("$message\n") x 2]);
    }
};

subtest 'a transport retired before its first registration stays inert' => sub {
    my $t = mk_ts(buf => 70000);
    $t->_retire_callbacks;
    my $calls = 0;
    $t->on_high_water(sub { ++$calls })->remove;
    my $drain = $t->on_drain(sub { ++$calls });
    $t->_check_watermarks;
    _drain();
    is $calls, 0, 'late registration cannot revive watermark delivery';
    $drain->remove;
};

subtest 'retirement preserves removal and ignores late registrations' => sub {
    my $t = mk_ts(buf => 70000);
    my $calls = 0;
    my $reg = $t->on_drain(sub { ++$calls });
    $t->_check_watermarks;
    is scalar(@drain_fires), 1, 'drain already armed';
    $t->_retire_callbacks;
    $t->_retire_callbacks;
    $reg->remove;
    my $weak;
    {
        my $capture = {};
        weaken($weak = $capture);
        $t->on_high_water(sub { $capture->{high} = ++$calls });
        $t->on_drain(sub { $capture->{low} = ++$calls });
    }
    ok !defined($weak), 'retired handle retains no late registrations';
    _drain();
    is $calls, 0, 'no callbacks during retirement or later drain';
};

subtest 'an armed drain owns callbacks only until delivery or cancellation' => sub {
    for my $deliver (0, 1) {
        my ($weak, $calls);
        $calls = 0;
        {
            my $t = mk_ts(buf => 70000);
            weaken($weak = $t);
            $t->on_drain(sub { ++$calls if $t->buffered_amount == 0 });
            $t->_check_watermarks;
            $t->_retire_callbacks;
        }
        is $calls, 0, 'retirement itself is silent';
        if ($deliver) { _drain() }
        else { @drain_fires = () }
        is $calls, $deliver, 'only a real drain delivers';
        ok !defined($weak), 'transport released after delivery or cancellation';
    }
};

subtest 'retiring inside a callback stops delivery and releases the handle' => sub {
    my $t = mk_ts();
    my $calls = 0;
    $t->on_high_water(sub { ++$calls; $t->_retire_callbacks });
    $t->on_high_water(sub { ++$calls });
    $t->on_drain(sub { $t->buffered_amount });
    $buf = 70000;
    $t->_check_watermarks;
    is $calls, 1, 'only the callback already running was delivered';
    is scalar(@drain_fires), 0, 'no drain armed after retirement';
    weaken($t);
    ok !defined($t), 'callbacks no longer own transport';
};

done_testing;
