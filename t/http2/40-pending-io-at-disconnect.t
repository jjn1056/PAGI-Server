use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use IO::Async::Stream;
use Future::AsyncAwait;
use FindBin;
use lib "$FindBin::Bin/../../lib";
use Socket qw(AF_UNIX SOCK_STREAM);

plan skip_all => "Server integration tests not supported on Windows" if $^O eq 'MSWin32';
BEGIN {
    require PAGI::Server::Protocol::HTTP2;
    PAGI::Server::Protocol::HTTP2->available
        or plan(skip_all => 'HTTP/2 not available (Net::HTTP2::nghttp2 0.014+ required)');
}

# ============================================================
# Test: RST_STREAM settles pending I/O (Core 0.7 / WWW 0.8)
# ============================================================
# The spec maps RST_STREAM to the standard abnormal-disconnect transition
# for that stream's scope. Pinned here, end-to-end over a real nghttp2
# client session:
# 1. A send Future parked on the stream (flow-control window exhausted, no
#    client WINDOW_UPDATEs) fails when the client resets the stream.
# 2. The resumed coroutine observes is_connected() false with the reason
#    set, and on_disconnect fired outside the application send call frame.
# 3. The application Future is NOT cancelled: post-disconnect cleanup that
#    must be resumed by the event loop still runs to completion.
# 4. A receive Future pending at RST_STREAM fails with the same reason.
#
# h1/WebSocket/SSE settlement coverage lives in
# t/61-pending-io-at-disconnect.t.

use PAGI::Server::Connection;
use PAGI::Server;
use PAGI::Server::Protocol::HTTP1;
use PAGI::Server::Protocol::HTTP2;

my $loop = IO::Async::Loop->new;
my $protocol = PAGI::Server::Protocol::HTTP1->new;

# ============================================================
# Helpers (lifted verbatim from t/http2/05-request-lifecycle.t, plus
# access_log silencing and small write watermarks so a flooding producer
# parks quickly).
# ============================================================

sub create_test_server {
    my (%args) = @_;
    my $server = PAGI::Server->new(
        app                  => $args{app} // sub { },
        host                 => '127.0.0.1',
        port                 => 0,
        quiet                => 1,
        access_log           => undef,
        http2                => 1,
        write_high_watermark => 8192,
        write_low_watermark  => 2048,
        %args,
    );
    $loop->add($server);
    return $server;
}

sub create_h2_connection {
    my (%overrides) = @_;

    socketpair(my $sock_a, my $sock_b, AF_UNIX, SOCK_STREAM, 0)
        or die "socketpair: $!";
    $sock_a->blocking(0);
    $sock_b->blocking(0);

    my $app = $overrides{app} // sub { };
    my $server = $overrides{server} // create_test_server(app => $app);

    my $stream = IO::Async::Stream->new(
        read_handle  => $sock_a,
        write_handle => $sock_a,
        on_read => sub { 0 },
    );

    my $conn = PAGI::Server::Connection->new(
        stream        => $stream,
        app           => $app,
        protocol      => $protocol,
        server        => $server,
        h2_protocol   => $server->{http2_protocol},
        alpn_protocol => 'h2',
    );

    $server->add_child($stream);
    $conn->start;

    return ($conn, $stream, $sock_b, $server);
}

sub create_client {
    my (%overrides) = @_;

    require Net::HTTP2::nghttp2::Session;
    return Net::HTTP2::nghttp2::Session->new_client(
        callbacks => {
            on_begin_headers   => $overrides{on_begin_headers}   // sub { 0 },
            on_header          => $overrides{on_header}          // sub { 0 },
            on_frame_recv      => $overrides{on_frame_recv}      // sub { 0 },
            on_data_chunk_recv => $overrides{on_data_chunk_recv} // sub { 0 },
            on_stream_close    => $overrides{on_stream_close}    // sub { 0 },
        },
    );
}

sub complete_h2_handshake {
    my ($client, $client_sock) = @_;

    # Read server's initial SETTINGS
    $loop->loop_once(0.1);
    my $server_settings = '';
    $client_sock->sysread($server_settings, 4096);

    # Client sends connection preface + SETTINGS
    $client->send_connection_preface;
    my $data = $client->mem_send;
    $client_sock->syswrite($data);
    $loop->loop_once(0.1);

    # Feed server settings to client
    $client->mem_recv($server_settings);

    # Server sends SETTINGS ACK
    $loop->loop_once(0.1);
    my $ack = '';
    $client_sock->sysread($ack, 4096);
    $client->mem_recv($ack) if length($ack);

    # Client sends SETTINGS ACK
    my $client_ack = $client->mem_send;
    $client_sock->syswrite($client_ack) if length($client_ack);
    $loop->loop_once(0.1);

    # Consume any remaining server data
    my $extra = '';
    $client_sock->sysread($extra, 4096);
    $client->mem_recv($extra) if length($extra);
}

# Drive the loop until $cond returns true or $timeout expires.
sub pump_until {
    my ($cond, $timeout) = @_;
    $timeout //= 10;
    my $deadline = time + $timeout;
    while (time < $deadline) {
        return 1 if $cond->();
        $loop->loop_once(0.05);
    }
    return $cond->() ? 1 : 0;
}

# ============================================================
# RST_STREAM settles a parked send; app future is not cancelled
# ============================================================

subtest 'RST_STREAM settles a parked send; cleanup still runs' => sub {
    my %obs = (started => 0, completed => 0, cb_count => 0);
    my $chunk = 'h' x 32768;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" unless $scope->{type} eq 'http';
        my $conn = $scope->{'pagi.connection'};

        my $in_send_frame = 0;
        $conn->on_disconnect(sub {
            my ($reason) = @_;
            $obs{cb_count}++;
            $obs{cb_reason}        = $reason;
            $obs{cb_in_send_frame} = $in_send_frame;
        });

        await $send->({
            type    => 'http.response.start',
            status  => 200,
            headers => [ [ 'content-type', 'application/octet-stream' ] ],
        });

        for my $n (1 .. 64) {
            $obs{started}++;
            $in_send_frame = 1;
            my $f = $send->({ type => 'http.response.body', body => $chunk, more => 1 });
            $in_send_frame = 0;
            my $ok = eval { await $f; 1 };
            $obs{completed}++ if $ok;
            unless ($ok) {
                $obs{failure} = [($f->failure)[1,2]];
                $obs{resumed} = {
                    connected => $conn->is_connected ? 1 : 0,
                    reason    => $conn->disconnect_reason,
                };
                last;
            }
        }

        # Post-disconnect cleanup that requires the event loop to resume
        # this coroutine again: only reachable if the application Future
        # was settled-with, not cancelled out from under, the app.
        await $loop->delay_future(after => 0.05);
        $obs{cleanup_ran}   = 1;
        $obs{app_completed} = 1;
        return;
    };

    my ($conn, $stream, $client_sock, $server) = create_h2_connection(app => $app);
    my $client = create_client();
    complete_h2_handshake($client, $client_sock);

    my $stream_id = $client->submit_request(
        method    => 'GET',
        path      => '/stream',
        scheme    => 'https',
        authority => 'localhost',
    );
    ok($stream_id, 'client opened a stream');
    $client_sock->syswrite($client->mem_send);

    # Do not read the socket and send no WINDOW_UPDATEs: the stream's
    # flow-control window exhausts and the producer parks.
    my $parked = 0;
    pump_until(sub {
        return 0 unless $obs{started} == $obs{completed} + 1;
        my ($s, $c) = ($obs{started}, $obs{completed});
        $loop->loop_once(0.2);
        $parked = ($obs{started} == $s && $obs{completed} == $c);
        return $parked;
    }, 8);
    ok($parked, 'a send is parked on the exhausted stream window')
        or diag("started=$obs{started} completed=$obs{completed}");

    # Client resets the stream (CANCEL).
    $client->submit_rst_stream($stream_id, 8);
    $client_sock->syswrite($client->mem_send);

    ok(pump_until(sub { $obs{app_completed} }, 10),
        'application completed after RST_STREAM (parked send did not hang)');
    is($obs{failure}, ['pagi.disconnected', $obs{resumed}{reason}], 'parked send failed with the scope reason');
    ok($obs{resumed}, 'application resumed from the parked send and observed disconnect');
    is($obs{resumed}{connected}, 0, 'resumed coroutine sees is_connected false');
    is($obs{resumed}{reason}, 'client_closed', 'RST_STREAM reports client_closed');
    is($obs{cb_count}, 1, 'on_disconnect fired exactly once');
    is($obs{cb_in_send_frame}, 0,
        'on_disconnect was not invoked inside the application send call frame');
    is($obs{cleanup_ran}, 1,
        'post-disconnect cleanup ran (application Future was not cancelled)');

    $server->shutdown->get;
    eval { $loop->remove($server) };
};

# ============================================================
# RST_STREAM fails a pending receive
# ============================================================

subtest 'RST_STREAM fails a pending receive' => sub {
    my %obs;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" unless $scope->{type} eq 'http';

        # Drain the request fully first: h2 delivers a bodyless request as
        # separate http.request events (headers, then end-of-stream).
        my $ev = await $receive->();
        $obs{first_type} = $ev->{type};
        while ($ev->{type} eq 'http.request' && $ev->{more}) {
            $ev = await $receive->();
        }
        $obs{request_drained} = 1;

        my ($first, $next) = ($receive->(), $receive->());
        $first->on_fail(sub { die "receive observer died\n" });
        await Future->wait_all($next);
        $obs{failure} = [($next->failure)[1,2]] if $next->is_failed;
        $obs{app_completed} = 1;
        return;
    };

    my ($conn, $stream, $client_sock, $server) = create_h2_connection(app => $app);
    my $client = create_client();
    complete_h2_handshake($client, $client_sock);

    my $stream_id = $client->submit_request(
        method    => 'GET',
        path      => '/',
        scheme    => 'https',
        authority => 'localhost',
    );
    ok($stream_id, 'client opened a stream');
    $client_sock->syswrite($client->mem_send);

    ok(pump_until(sub { $obs{request_drained} }, 5), 'app drained the request events');
    is($obs{first_type}, 'http.request', 'first event is http.request');

    $client->submit_rst_stream($stream_id, 8);
    $client_sock->syswrite($client->mem_send);

    ok(pump_until(sub { $obs{app_completed} }, 10),
        'application completed after RST_STREAM (pending receive did not hang)');
    is($obs{failure}, ['pagi.disconnected', 'client_closed'], 'pending receive reports the reset');

    $server->shutdown->get;
    eval { $loop->remove($server) };
};

# ============================================================
# Connection-level teardown: every event names the object's own reason
# ============================================================
# Www.pod "Meaning per scope", Agreement with disconnect events, is a MUST:
# "the event's reason and the object's disconnect_reason MUST be the same
# token". A per-stream teardown records its token on the stream, but a
# CONNECTION-level one (read_error, write_error, server_shutdown,
# client_timeout, idle_timeout) never does -- so the sweep that settles parked
# receives has to take the reason from the teardown itself. It previously
# hardcoded 'client_closed' there while _handle_disconnect marked the very
# same objects with the real token, and the two disagreed.
#
# One connection, one sse stream and one websocket stream, both parked on
# receive, then the connection dies with a read error.

subtest 'connection-level teardown: SSE failure and WebSocket event agree with their scopes' => sub {
    my %obs;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        my $kind = $scope->{type};
        return unless $kind eq 'sse' || $kind eq 'websocket';
        my $c = $scope->{'pagi.connection'};

        await $receive->();                          # sse.request / websocket.connect
        if ($kind eq 'websocket') {
            await $send->({ type => 'websocket.accept' });
        }
        else {
            await $send->({ type => 'sse.start' });
        }
        $obs{"${kind}_started"} = 1;

        my $read = $receive->();
        await Future->wait_all($read);
        my $ev = $read->is_failed ? [($read->failure)[1,2]] : $read->get;
        $obs{"${kind}_event"}  = $ev;
        # State Transition Order: steps 1-4 precede step 5, so reading the
        # object here is race-free by construction.
        $obs{"${kind}_reason"} = $c->disconnect_reason;
        $obs{"${kind}_done"}   = 1;
    };

    my ($conn, $stream, $client_sock, $server) = create_h2_connection(app => $app);
    my $client = create_client();
    complete_h2_handshake($client, $client_sock);

    $client->submit_request(
        method => 'GET', path => '/events', scheme => 'http', authority => 'localhost',
        headers => [['accept', 'text/event-stream']],
    );
    $client->submit_request(
        method => 'CONNECT', path => '/socket', scheme => 'https', authority => 'localhost',
        headers => [[':protocol', 'websocket'], ['sec-websocket-version', '13']],
        body    => sub { undef },
    );
    $client_sock->syswrite($client->mem_send);

    ok(pump_until(sub { $obs{sse_started} && $obs{websocket_started} }, 10),
        'both streams reached the application and started their responses');

    # The exact entry point IO::Async uses for a failed read on this socket.
    # A connection-level end: nothing names a per-stream reason.
    $conn->{stream}->maybe_invoke_event(on_read_error => 32);   # EPIPE

    ok(pump_until(sub { $obs{sse_done} && $obs{websocket_done} }, 10),
        'both parked receives settled');

    is($obs{sse_event}, ['pagi.disconnected', $obs{sse_reason}], 'SSE failure carries the recorded reason');
    isnt($obs{sse_reason}, 'client_closed',
        'and it is the real teardown reason, not the client_closed default');

    is($obs{websocket_event}{type}, 'websocket.disconnect', 'websocket scope got websocket.disconnect');
    is($obs{websocket_event}{code}, 1006, 'code 1006: no close handshake');
    is($obs{websocket_event}{reason}, $obs{websocket_reason},
        'websocket event reason equals the object disconnect_reason');
    isnt($obs{websocket_reason}, 'client_closed',
        'and it is the real teardown reason, not the client_closed default');

    $server->shutdown->get;
    eval { $loop->remove($server) };
};

# NO_ERROR is also a valid peer reset. Neither reset code lets a send
# awakened by teardown append data, even while the stream entry survives.
for my $more (0, 1) {
    for my $code (0, 8) {
        subtest "peer reset $code during a blocked send with more=$more" => sub {
            my ($state, $blocked, $returned, $sibling, %status, @log);
            my $app = async sub {
                my ($scope, $receive, $send) = @_;
                if ($scope->{path} eq '/other') {
                    await $send->({ type => 'http.response.start', status => 204, headers => [] });
                    await $send->({ type => 'http.response.body', body => '' });
                    return;
                }
                $state = $scope->{'pagi.connection'};
                await $send->({ type => 'http.response.start', status => 200, headers => [] });
                await $send->({ type => 'http.response.body', body => ('a' x 131072), more => 1 });
                $blocked = $send->({ type => 'http.response.body', body => 'last', more => $more });
                await Future->wait_all($blocked);
                $returned = 1;
            };
            my $server = create_test_server(app => $app,
                log_level => 'warn', logger => sub { push @log, $_[0]{message} });
            my ($conn, $stream, $sock) = create_h2_connection(app => $app, server => $server);
            my $client = create_client(on_header => sub {
                my ($id, $name, $value) = @_;
                $status{$id} = $value if $name eq ':status';
                return 0;
            });
            complete_h2_handshake($client, $sock);
            my %get = (method => 'GET', scheme => 'https', authority => 'localhost');
            my $id = $client->submit_request(%get, path => '/stream');
            $sock->syswrite($client->mem_send);
            ok(pump_until(sub { $blocked && !$blocked->is_ready }, 3), 'send waits for window');
            my $entry = $conn->{h2_streams}{$id};
            my $bytes = $entry->{send_queue_bytes};
            $client->submit_rst_stream($id, $code);
            $sibling = $client->submit_request(%get, path => '/other');
            $sock->syswrite($client->mem_send);
            ok(pump_until(sub { $returned }, 3), 'reset releases the blocked send');
            is([$blocked->is_failed ? ($blocked->failure)[1,2] : ()],
                ['pagi.disconnected', 'client_closed'], 'interrupted write reports reset');
            is($state->disconnect_reason, 'client_closed', 'the peer ended this stream');
            ok(!$state->response_complete, 'the response did not finish');
            is($entry->{send_queue_bytes}, $bytes, 'no bytes enqueued after reset');
            ok(pump_until(sub {
                my $buf;
                $client->mem_recv($buf) if $sock->sysread($buf, 65536);
                return $status{$sibling};
            }, 3), 'the sibling stream received headers');
            is($status{$sibling}, 204, 'the sibling response succeeded');
            is([grep { /incomplete|without completing/ } @log], [], 'no incomplete response warning');
            $server->shutdown->get;
            $loop->remove($server);
        };
    }
}

subtest 'a watermark callback can abort before the next filehandle read' => sub {
    my ($at_abort, $after, $failure);
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        my $bytes = 'x' x 512_000;
        open my $fh, '<', \$bytes or die $!;
        my $state = $scope->{'pagi.connection'};
        $scope->{'pagi.transport'}->on_high_water(sub {
            $at_abort = tell $fh;
            $state->abort('water');
        });
        await $send->({type => 'http.response.start', status => 200, headers => []});
        my $body = $send->({type => 'http.response.body', fh => $fh});
        await Future->wait_all($body);
        $after = tell $fh;
        $failure = [($body->failure)[1,2]] if $body->is_failed;
    };
    my ($conn, $stream, $sock, $server) = create_h2_connection(app => $app);
    my $client = create_client();
    complete_h2_handshake($client, $sock);
    $client->submit_request(method => 'GET', path => '/', scheme => 'https', authority => 'localhost');
    $sock->syswrite($client->mem_send);
    ok pump_until(sub { defined $after }, 2);
    ok $at_abort && $at_abort < 512_000, 'aborted partway through';
    is $after, $at_abort, 'no extra chunk consumed';
    is $failure, ['pagi.disconnected', 'app_abort'];
    $stream->close_now;
    $server->shutdown->get;
    eval { $loop->remove($server) };
};

done_testing;
