use strict;
use warnings;
use Test2::V0;
use FindBin;
use lib "$FindBin::Bin/../lib";
use PAGI::Server;
use PAGI::Server::Connection;

# Drive real IO::Async timers with a virtual clock. Advancing through an
# obsolete deadline must not shorten the next wait or interrupt the app.
{
    package DeadlineLoop;
    use parent 'IO::Async::Loop::Poll';

    sub time { $_[0]->{now} }

    sub watch_time {
        my ($self, %args) = @_;
        my $id = ++$self->{serial};
        my $due = $args{at} // ($self->time + $args{after});
        $self->{alarms}{$id} = [$due, $args{code}];
        return $id;
    }

    sub unwatch_time { delete $_[0]->{alarms}{$_[1]} }

    sub advance {
        my ($self, $until) = @_;
        my $alarms = $self->{alarms} // {};
        while (keys %$alarms) {
            my ($id) = sort { $alarms->{$a}[0] <=> $alarms->{$b}[0] } keys %$alarms;
            last if $alarms->{$id}[0] > $until;
            my ($due, $fire) = @{ delete $alarms->{$id} };
            $self->{now} = $due;
            $fire->();
        }
        $self->{now} = $until;
    }
}

my $loop = DeadlineLoop->new;
$loop->{now} = 100;
my $server = PAGI::Server->new(app => sub {}, quiet => 1);
$loop->add($server);
my $conn = PAGI::Server::Connection->new(
    server => $server, app => sub {}, protocol => undef, timeout => 10,
);
my @expired;
no warnings 'redefine';
local *Time::HiRes::time = sub () { $loop->time };
local *PAGI::Server::Connection::_handle_disconnect_and_close = sub {
    push @expired, [$loop->time, $_[1]];
};

$conn->_start_idle_timer;
my $first_alarm = $loop->{serial};
$loop->advance(108);
$conn->_pause_idle_timer;
$loop->advance(109);
$conn->{_served_a_request} = 1;
$conn->_restart_idle_timer;
is($loop->{serial}, $first_alarm, 'a fast request reuses the outstanding wakeup');
$loop->advance(110);
is(scalar keys %{$loop->{alarms}}, 1, 'one replacement alarm at the extended deadline');
$loop->advance(118);
is(\@expired, [], 'a short handler gives the next request a full timeout');
$conn->_pause_idle_timer;
$loop->advance(135);
is(scalar keys %{$loop->{alarms}}, 0, 'a paused connection does not repeatedly wake up');
is(\@expired, [], 'previous deadline cannot interrupt a long handler');

$conn->_restart_idle_timer;
$loop->advance(143);
$conn->_reset_idle_timer;
$loop->advance(152);
is(\@expired, [], 'body activity moves the deadline past the original wakeup');
$loop->advance(153);
is(\@expired, [[153, 'keepalive_timeout']], 'expiry uses the latest deadline exactly once');

$conn->_stop_idle_timer;
$conn->_start_idle_timer;
$loop->advance(155);
$conn->_stop_idle_timer;
$conn->_reset_idle_timer;
$conn->_restart_idle_timer;
$loop->advance(180);
is(scalar @expired, 1, 'a removed timer cannot be revived by late activity');
$conn->_start_idle_timer;
my $before = $loop->{serial};
for (1 .. 20) {
    $loop->advance(180 + $_ / 4);
    $conn->_pause_idle_timer;
    $conn->_restart_idle_timer;
}
is($loop->{serial}, $before, 'a burst of keep-alive responses leaves the timer queued');
$loop->advance(194);
is(scalar @expired, 1, 'stale alarm does not cut short the last idle interval');
$loop->advance(195);
is($expired[1], [195, 'keepalive_timeout'], 'no extra timeout is added at the stale alarm');
$conn->_stop_idle_timer;
$conn->{timeout} = 0;
$conn->_start_idle_timer;
$conn->_restart_idle_timer;
is(scalar keys %{$loop->{alarms}}, 0, 'timeout zero schedules nothing');
done_testing;
