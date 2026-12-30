use strict;
use warnings;
use Test2::V0;
use Scalar::Util qw(weaken refaddr);
use PAGI::Server::Connection;
use PAGI::Server::Protocol::HTTP1;

{ package TestStream; sub configure {} }
my $proto = PAGI::Server::Protocol::HTTP1->new;
my $conn = PAGI::Server::Connection->new(stream => bless({}, "TestStream"), protocol => $proto, write_high_watermark => 10);
my ($request) = $proto->parse_request("GET / HTTP/1.1\r\nHost: example.org\r\nCookie: a=1\r\nX-Mid: 2\r\nCookie: b=2\r\nX-End: 3\r\n\r\n");
is($request->{headers}, [['host','example.org'],['cookie','a=1; b=2'],['x-mid','2'],['x-end','3']], 'cookie merge preserves field order');
my $one = $conn->_create_scope($request);
my $cs = $one->{'pagi.connection'};
my $ts = $one->{'pagi.transport'};
ok(!(grep { exists $cs->{$_} } qw(on_complete on_disconnect on_end)), 'no unused terminal registries');
ok(!(grep { exists $ts->{$_} } qw(_high_water_callbacks _drain_callbacks)), 'no unused transport registries');
$cs->_mark_complete;
my $late = 0;
$cs->on_complete(sub { ++$late });
is($late,1,'late completion callback is immediate without a registry');
my ($next) = $proto->parse_request("GET / HTTP/1.1\r\nHost: example.org\r\n\r\n");
my $two = $conn->_create_scope($next);
for my $key (qw(pagi.connection pagi.transport headers state extensions server pagi)) {
    isnt(refaddr($one->{$key}),refaddr($two->{$key}),"$key remains private to the scope");
}
my $transport = $two->{'pagi.transport'};
my @events;
$transport->on_high_water(sub { push @events, 'high' });
$transport->on_drain(sub { push @events, 'drain' });
my $high = 0;
$ts->on_high_water(sub { ++$high });
$conn->{_held_bytes} = 10000000;
$transport->_check_watermarks;
$transport->_check_watermarks;
is($transport->buffered_amount, 10000000, 'held bytes included');
is(\@events, ['high'], 'one high callback per crossing');
$conn->{_held_bytes} = 0;
$conn->_check_drain_waiters;
is(\@events, ['high','drain'], 'drain delivered to the new scope');
is($high,0,'another scope cannot trigger old callbacks');
ok($two->{'pagi.connection'}->is_connected, 'old completion did not end the new request');
weaken(my $weak = $conn);
undef $conn;
ok(!defined $weak,'retained scopes and weak transport sources do not keep connection alive');
is($ts->buffered_amount,0,'retained transport observes teardown');
is($ts->high_water_mark, undef, 'no high watermark after teardown');
is($ts->low_water_mark, undef, 'no low watermark after teardown');
done_testing;
