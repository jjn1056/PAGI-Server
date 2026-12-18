use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use IO::Async::Stream;
use Future;
use Future::AsyncAwait;
use Time::HiRes qw(time);
use FindBin;
use lib "$FindBin::Bin/../../lib";
use Socket qw(AF_UNIX SOCK_STREAM);

plan skip_all => "Server integration tests not supported on Windows" if $^O eq 'MSWin32';
BEGIN {
    require PAGI::Server::Protocol::HTTP2;
    PAGI::Server::Protocol::HTTP2->available
        or plan(skip_all => 'HTTP/2 not available (Net::HTTP2::nghttp2 0.014+ required)');
}

# PAGI::Spec::Www "Sends Are Sequential" over HTTP/2 (h2c): an
# application may issue a send while an earlier one still waits on its
# stream's backpressure; the server processes the stream's sends in the
# order they were called. The client here reads only when the test pumps
# it, so the server's per-stream send queue stays above its high watermark
# for as long as a case needs (curl's window would hide the backpressure).

use PAGI::Server;
use PAGI::Server::Connection;
use PAGI::Server::Protocol::HTTP1;

my $loop = IO::Async::Loop->new;
my $HIGH = 256 * 1024;
my $LOW  = 16 * 1024;

# An in-process connection on a socketpair, with the watermarks above.
sub open_h2c {
    my ($app) = @_;
    my $server = PAGI::Server->new(
        app => $app, host => '127.0.0.1', port => 0, quiet => 1, access_log => undef,
        http2 => 1, write_high_watermark => $HIGH, write_low_watermark => $LOW,
    );
    $loop->add($server);
    socketpair(my $server_sock, my $client_sock, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
    $_->blocking(0) for $server_sock, $client_sock;
    my $stream = IO::Async::Stream->new(
        read_handle => $server_sock, write_handle => $server_sock, on_read => sub { 0 },
    );
    my $conn = PAGI::Server::Connection->new(
        stream => $stream, app => $app, protocol => PAGI::Server::Protocol::HTTP1->new,
        server => $server, h2_protocol => $server->{http2_protocol},
        h2c_enabled => $server->{h2c_enabled}, extensions => $server->{extensions},
        write_high_watermark => $HIGH, write_low_watermark => $LOW,
    );
    $server->add_child($stream);
    $conn->start;
    return { server => $server, conn => $conn, stream => $stream, sock => $client_sock };
}

# A client that records the stream's body and frame events.
sub h2_client {
    my ($h) = @_;
    require Net::HTTP2::nghttp2::Session;
    $h->{body} = '';
    $h->{events} = [];
    $h->{client} = Net::HTTP2::nghttp2::Session->new_client(callbacks => {
        on_begin_headers   => sub { 0 },
        on_header          => sub { 0 },
        on_data_chunk_recv => sub { $h->{body} .= $_[1]; 0 },
        on_frame_recv      => sub {
            my ($frame) = @_;
            push @{ $h->{events} }, 'END_STREAM at ' . length($h->{body})
                if $frame->{stream_id} && ($frame->{flags} & 1);
            0;
        },
        on_stream_close    => sub { $h->{closed} = 1; 0 },
    });
    $h->{client}->send_connection_preface;
    return $h;
}

# One round: the server runs, then the client reads at most $slice bytes
# (none with 0) and writes what it has to say (WINDOW_UPDATEs, RST_STREAM).
sub pump {
    my ($h, $slice) = @_;
    $loop->loop_once(0.005);
    if ($slice) {
        my $n = sysread($h->{sock}, my $buf, $slice);
        $h->{client}->mem_recv($buf) if $n;
    }
    my $out = $h->{client}->mem_send;
    syswrite($h->{sock}, $out) if length $out;
}

sub pump_until {
    my ($h, $slice, $cond, $secs) = @_;
    my $deadline = time + ($secs // 20);
    pump($h, $slice) until $cond->() || time > $deadline;
    return $cond->();
}

sub request {
    my ($h, %headers) = @_;
    $h->{client}->submit_request(
        method => 'GET', path => '/', scheme => 'http', authority => 'localhost',
        headers => [ map { [$_ => $headers{$_}] } sort keys %headers ],
    );
    pump($h, 16384) for 1 .. 5;
}

sub queue_bytes {
    my ($h) = @_;
    my $ss = $h->{conn}{h2_streams}{1} or return 0;
    return $ss->{send_queue_bytes} // 0;
}

sub finish {
    my ($h) = @_;
    $h->{stream}->close_now;
    $loop->remove($h->{server});
}

subtest 'a send issued while an earlier one waits on backpressure goes out after it' => sub {
    my %seen;
    my $go = $loop->new_future;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'http';
        await $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
        my $first = $send->({ type => 'http.response.body', body => 'x' x 1_000_000, more => 1 });
        my $a = $send->({ type => 'http.response.body', body => "\nMARK-A\n", more => 1 });
        $seen{a} = $a;
        await $go;
        $seen{a_pending_at_b} = !$a->is_ready;
        my $b = $send->({ type => 'http.response.body', body => "\nMARK-B\n", more => 1 });
        await Future->needs_all($first, $a, $b);
        await $send->({ type => 'http.response.body', body => "\nEND\n", more => 0 });
    };
    my $h = h2_client(open_h2c($app));
    request($h);
    # B is issued once the queue has drained below the high watermark while
    # A still waits (for the low one).
    ok(pump_until($h, 4096, sub {
        $go->done if !$go->is_ready && $seen{a} && !$seen{a}->is_ready && queue_bytes($h) < $HIGH;
        $go->is_ready;
    }), 'B was issued while A waited');
    ok(pump_until($h, 65536, sub { $h->{closed} }), 'the response completed');
    ok($seen{a_pending_at_b}, 'A was still pending when B was issued');
    my ($a, $b) = (index($h->{body}, 'MARK-A'), index($h->{body}, 'MARK-B'));
    ok($a > 0 && $b > 0 && $a < $b, "A before B, the order they were called (A at $a, B at $b)");
    finish($h);
};

subtest 'sse.close behind a waiting send ends the stream after it' => sub {
    my %seen;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'sse';
        await $send->({ type => 'sse.start' });
        my $big = $send->({ type => 'sse.send', data => 'B' x 1_000_000 });
        my $a = $send->({ type => 'sse.send', event => 'marker', data => 'AFTER-PARK-MARKER' });
        $seen{a_pending} = !$a->is_ready;
        my $close = $send->({ type => 'sse.close' });
        await Future->needs_all($big, $a, $close);
    };
    my $h = h2_client(open_h2c($app));
    request($h, accept => 'text/event-stream');
    ok(pump_until($h, 4096, sub { $h->{closed} }), 'the stream ended');
    ok($seen{a_pending}, 'the marker was still pending when sse.close was issued');
    my $marker = index($h->{body}, 'AFTER-PARK-MARKER');
    ok($marker > 0, 'the marker arrived');
    is($h->{events}, ['END_STREAM at ' . length $h->{body}], 'END_STREAM came after every byte, the marker included');
    finish($h);
};

subtest 'an SSE stream ends -- for pagi.connection too -- only after the sends before sse.close' => sub {
    my %seen;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'sse';
        my $conn = $scope->{'pagi.connection'};
        await $send->({ type => 'sse.start' });
        my $big = $send->({ type => 'sse.send', data => 'B' x 1_000_000 });
        my $a = $send->({ type => 'sse.send', event => 'marker', data => 'MARKER' });
        my $close = $send->({ type => 'sse.close' });
        $seen{a_pending} = !$a->is_ready;
        $seen{complete_at_close} = $conn->response_complete ? 1 : 0;
        $seen{connected_at_close} = $conn->is_connected ? 1 : 0;
        await Future->needs_all($big, $a, $close);
        $seen{complete_after} = $conn->response_complete ? 1 : 0;
    };
    my $h = h2_client(open_h2c($app));
    request($h, accept => 'text/event-stream');
    ok(pump_until($h, 4096, sub { exists $seen{complete_after} }), 'every send settled');
    ok($seen{a_pending}, 'the marker was still pending when sse.close was issued');
    is($seen{complete_at_close}, 0, 'the stream was not yet complete when sse.close was called');
    is($seen{connected_at_close}, 1, 'nor was the connection reported closed');
    is($seen{complete_after}, 1, 'it was complete once the sends before it were written');
    finish($h);
};

subtest 'buffered_amount counts every send accepted and not yet written' => sub {
    my %seen;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'http';
        await $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
        my @sent = map { $send->({ type => 'http.response.body', body => 'x' x 10_000, more => 1 }) } 1 .. 50;
        $seen{buffered} = $scope->{'pagi.transport'}->buffered_amount;
        push @sent, $send->({ type => 'http.response.body', body => '', more => 0 });
        await Future->needs_all(@sent);
    };
    my $h = h2_client(open_h2c($app));
    request($h);
    ok(pump_until($h, 65536, sub { $h->{closed} }), 'the response completed');
    is(length $h->{body}, 500_000, 'every byte arrived');
    # A stream's buffered_amount is its own queue; what nghttp2 has already
    # framed onto the shared connection -- at most the client's initial
    # flow-control window, 65,535 bytes -- has left it.
    ok($seen{buffered} >= 50 * 10_000 - 65_535,
        "right after 50 unawaited 10 KB sends, buffered_amount is $seen{buffered}");
    finish($h);
};

subtest 'a cancelled send does not hold up the sends behind it' => sub {
    my %seen;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'http';
        await $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
        my $big = $send->({ type => 'http.response.body', body => '1' x 1_000_000, more => 1 });
        my $a = $send->({ type => 'http.response.body', body => "\nMARK-A\n", more => 1 });
        $seen{a_pending} = !$a->is_ready;
        $a->cancel;
        my $b = $send->({ type => 'http.response.body', body => "\nMARK-B\n", more => 1 });
        await Future->needs_all($big, $b);
        $seen{b_done} = $b->is_done;
        await $send->({ type => 'http.response.body', body => "\nEND\n", more => 0 });
    };
    my $h = h2_client(open_h2c($app));
    request($h);
    ok(pump_until($h, 65536, sub { $h->{closed} }), 'the response completed');
    ok($seen{a_pending}, 'A was pending when the application cancelled it');
    ok($seen{b_done}, 'B completed');
    like($h->{body}, qr/MARK-B\n\nEND\n\z/, 'and arrived, before the end');
    finish($h);
};

subtest 'a reset fails queued and late sends and preserves earlier successes' => sub {
    my (%seen, @after);
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'http';
        await $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
        my @queued = map { $send->({ type => 'http.response.body', body => 'q' x 60_000, more => 1 }) } 1 .. 30;
        $seen{queued} = \@queued;
        await $receive->();       # GET with no request body
        my $read = $receive->();
        await Future->wait_all($read);
        $seen{failure} = [($read->failure)[1,2]] if $read->is_failed;
        push @after, $send->({ type => 'http.response.body', body => 'AFTER-RESET', more => 1 }) for 1 .. 3;
        $seen{late_ready} = grep { $_->is_ready } @after;
        await Future->wait_all(@queued, @after);
        $seen{settled} = 1;
    };
    my $h = h2_client(open_h2c($app));
    request($h);
    ok(pump_until($h, 0, sub { $seen{queued} }, 5), 'sends were queued');
    my @queued = @{ $seen{queued} // [] };
    my @pending = grep { !$_->is_ready } @queued;
    my @done = grep { $_->is_done } @queued;
    ok(scalar @pending, scalar(@pending) . ' sends pending before reset');
    is(scalar(@done) + @pending, 30, 'each send was successful or pending');
    $h->{client}->submit_rst_stream(1, 8);    # CANCEL
    ok(pump_until($h, 65536, sub { $seen{settled} }), 'every send settled');
    my $failure = ['pagi.disconnected', 'client_closed'];
    is($seen{failure}, $failure, 'the parked receive failed on reset');
    is($seen{late_ready}, 0, 'all late sends yielded');
    is([map { $_->is_failed ? [($_->failure)[1,2]] : undef } @pending, @after],
        [($failure) x (@pending + 3)], 'every pending and late send failed on reset');
    is(scalar(grep { $_->is_done } @done), scalar @done, 'earlier successes stayed successful');
    finish($h);
};

subtest 'a reset releases a blocked SSE send without queuing its event' => sub {
    my $blocked;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        await $send->({ type => 'sse.start' });
        await $send->({ type => 'sse.send', data => 'x' x 1_000_000 });
        $blocked = $send->({ type => 'sse.send', data => 'AFTER-RESET' });
        await Future->wait_all($blocked);
    };
    my $h = h2_client(open_h2c($app));
    request($h, accept => 'text/event-stream');
    ok $blocked && !$blocked->is_ready, 'second event is waiting for drain';
    my $stream = $h->{conn}{h2_streams}{1};
    $h->{client}->submit_rst_stream(1, 8);
    ok pump_until($h, 0, sub { $blocked && $blocked->is_ready }, 5), 'send settled';
    is [$blocked && $blocked->is_failed ? ($blocked->failure)[1,2] : ()],
        ['pagi.disconnected', 'client_closed'], 'send failed on reset';
    unlike join('', @{$stream->{send_queue}}), qr/AFTER-RESET/,
        'the second event never entered the closed stream queue';
    finish($h);
};

subtest 'a queued burst crosses the watermarks once each way' => sub {
    my (@high, @drain, %seen);
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'http';
        my $t = $scope->{'pagi.transport'};
        $t->on_high_water(sub { push @high, $t->buffered_amount });
        $t->on_drain(sub { push @drain, $t->buffered_amount });
        await $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
        my @sent = map { $send->({ type => 'http.response.body', body => 'x' x 100_000, more => 1 }) } 1 .. 20;
        $seen{pending} = grep { !$_->is_ready } @sent;
        push @sent, $send->({ type => 'http.response.body', body => "\nEND\n", more => 0 });
        await Future->needs_all(@sent);
    };
    my $h = h2_client(open_h2c($app));
    request($h);
    ok(pump_until($h, 4096, sub { $h->{closed} }, 60), 'the response completed');
    ok($seen{pending} >= 15, "$seen{pending} sends were queued unawaited");
    is(scalar @high, 1, 'on_high_water fired once') or diag "at: @high";
    is(scalar @drain, 1, 'on_drain fired once') or diag "at: @drain";
    ok(!grep({ $_ >= $LOW } @drain), "on_drain fired below the low mark (@drain)");
    finish($h);
};

subtest 'a parked stream does not hold up another stream on the connection' => sub {
    my (%seen, @closed, %path);
    my $slow_queued = $loop->new_future;
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "unsupported\n" unless $scope->{type} eq 'http';
        if ($scope->{path} eq '/slow') {
            await $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
            my $big = $send->({ type => 'http.response.body', body => 'S' x 1_000_000, more => 1 });
            my $next = $send->({ type => 'http.response.body', body => "\nSLOW-END\n", more => 0 });
            $seen{slow_waiting} = !$next->is_ready;
            $slow_queued->done;
            await Future->needs_all($big, $next);
            return;
        }
        # The slow stream now holds its turn, waiting for its client to read;
        # a send on this stream is taken at once all the same.
        await $slow_queued;
        my $start = $send->({ type => 'http.response.start', status => 200, headers => [['content-type', 'text/plain']] });
        $seen{fast_start_at_once} = $start->is_ready ? 1 : 0;
        await $start;
        await $send->({ type => 'http.response.body', body => 'FAST', more => 0 });
    };
    my $h = h2_client(open_h2c($app));
    $h->{client} = Net::HTTP2::nghttp2::Session->new_client(callbacks => {
        on_begin_headers => sub { 0 }, on_header => sub { 0 }, on_frame_recv => sub { 0 },
        on_data_chunk_recv => sub { 0 },
        on_stream_close => sub { push @closed, $path{ $_[0] }; 0 },
    });
    $h->{client}->send_connection_preface;
    for my $path ('/slow', '/fast') {
        my $sid = $h->{client}->submit_request(method => 'GET', path => $path, scheme => 'http',
            authority => 'localhost', headers => []);
        $path{$sid} = $path;
    }
    ok(pump_until($h, 4096, sub { @closed == 2 }, 60), 'both streams completed');
    ok($seen{slow_waiting}, 'the slow stream had a send waiting its turn');
    is($seen{fast_start_at_once}, 1, "the other stream's send was taken at once");
    finish($h);
};

done_testing;
