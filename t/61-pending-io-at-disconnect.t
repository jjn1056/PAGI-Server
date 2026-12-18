#!/usr/bin/env perl

# =============================================================================
# Test: Settlement of pending I/O at disconnect (Core 0.7 / WWW 0.8)
#
# Pins the now-normative contract end-to-end over real sockets:
# 1. A send Future parked on backpressure when the client disconnects
#    fails with the reason recorded on the scope.
# 2. The resumed coroutine observes the connection-state transition already
#    complete: is_connected() false, disconnect_reason() set (Www.pod
#    State Transition Order invariant).
# 3. on_disconnect callbacks are never invoked synchronously within the
#    application's call into $send (callback invocation context).
# 4. Abnormal HTTP and SSE reads fail with the scope reason. A WebSocket
#    keeps its close event and metadata.
#
# HTTP/2 coverage (RST_STREAM settlement) lives in
# t/http2/40-pending-io-at-disconnect.t.
# =============================================================================

use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use IO::Socket::INET;
use Socket qw(SO_RCVBUF SOL_SOCKET);
use Future::AsyncAwait;

use PAGI::Server;

plan skip_all => "Server integration tests not supported on Windows" if $^O eq 'MSWin32';

my $loop = IO::Async::Loop->new;

# Small server-side watermarks so a flooding producer parks on the drain
# waiter quickly once the kernel buffers stop absorbing writes.
sub start_server {
    my ($app) = @_;
    my $server = PAGI::Server->new(
        app                  => $app,
        host                 => '127.0.0.1',
        port                 => 0,
        quiet                => 1,
        access_log           => undef,
        write_high_watermark => 8192,
        write_low_watermark  => 2048,
    );
    $loop->add($server);
    $server->listen->get;
    return $server;
}

sub connect_client {
    my ($port) = @_;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 2,
    ) or die "Cannot connect: $!";
    # Shrink the client's receive window so an unread response backs up
    # into the server quickly.
    $sock->sockopt(SO_RCVBUF, 4096);
    $sock->blocking(0);
    return $sock;
}

# Drive the loop until $cond returns true or $timeout expires; returns the
# final truth of $cond.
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

sub shutdown_server {
    my ($server) = @_;
    $server->shutdown->get;
    eval { $loop->remove($server) };
}

# =============================================================================
# 1. HTTP: parked send fails; state updated on resume; callback context
# =============================================================================

subtest 'h1 http: parked send fails at abrupt disconnect' => sub {
    my %obs = (started => 0, completed => 0, cb_count => 0);
    my $chunk = 'x' x 65536;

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

        for my $n (1 .. 400) {
            $obs{started}++;
            $in_send_frame = 1;
            my $f = $send->({ type => 'http.response.body', body => $chunk, more => 1 });
            $in_send_frame = 0;
            my $ok = eval { await $f; 1 };
            $obs{completed}++ if $ok;
            unless ($ok) {
                $obs{failure} = [($f->failure)[1,2]];
                # The invariant under test: by the time the awaiting
                # coroutine resumes, the transition is already complete.
                $obs{resumed} = {
                    connected => $conn->is_connected ? 1 : 0,
                    reason    => $conn->disconnect_reason,
                };
                last;
            }
        }
        $obs{app_completed} = 1;
        return;
    };

    my $server = start_server($app);
    my $sock   = connect_client($server->port);
    syswrite($sock, "GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n");

    # Read a little of the response so the exchange is established, then
    # stop reading entirely so the server's buffers fill.
    my $got = '';
    pump_until(sub {
        my $buf;
        my $n = sysread($sock, $buf, 4096);
        $got .= $buf if defined $n && $n > 0;
        return $got =~ /200 OK/;
    }, 5);
    like($got, qr/200 OK/, 'response started');

    # Wait until the producer is genuinely parked: one send started and not
    # completing across two consecutive observations.
    my $parked = 0;
    pump_until(sub {
        return 0 unless $obs{started} == $obs{completed} + 1;
        my ($s, $c) = ($obs{started}, $obs{completed});
        $loop->loop_once(0.2);
        $parked = ($obs{started} == $s && $obs{completed} == $c);
        return $parked;
    }, 8);
    ok($parked, 'a send is parked on backpressure')
        or diag("started=$obs{started} completed=$obs{completed}");

    close($sock);

    ok(pump_until(sub { $obs{app_completed} }, 10),
        'application completed after disconnect (parked send did not hang)');
    is($obs{failure}, ['pagi.disconnected', $obs{resumed}{reason}], 'parked send failed with the scope reason');
    ok($obs{resumed}, 'application resumed from the parked send and observed disconnect');
    is($obs{resumed}{connected}, 0, 'resumed coroutine sees is_connected false');
    like($obs{resumed}{reason}, qr/^(client_closed|write_error|read_error)$/,
        'resumed coroutine sees a standard disconnect reason');
    is($obs{cb_count}, 1, 'on_disconnect fired exactly once');
    is($obs{cb_in_send_frame}, 0,
        'on_disconnect was not invoked inside the application send call frame');
    is($obs{cb_reason}, $obs{resumed}{reason}, 'callback and accessor agree on the reason');

    shutdown_server($server);
};

# =============================================================================
# 2. HTTP: pending receive fails on client loss
# =============================================================================

subtest 'h1 http: pending receive fails on client loss' => sub {
    my %obs;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" unless $scope->{type} eq 'http';

        my $first = await $receive->();
        $obs{first_type} = $first->{type};
        $obs{first_done} = 1;

        my $second = $receive->();
        await Future->wait_all($second);
        $obs{failure} = [($second->failure)[1,2]] if $second->is_failed;
        $obs{reason} = $scope->{'pagi.connection'}->disconnect_reason;
        $obs{app_completed} = 1;
        return;
    };

    my $server = start_server($app);
    my $sock   = connect_client($server->port);
    syswrite($sock, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");

    ok(pump_until(sub { $obs{first_done} }, 5), 'app consumed the request event');
    is($obs{first_type}, 'http.request', 'first event is http.request');

    close($sock);

    ok(pump_until(sub { $obs{app_completed} }, 10),
        'application completed after disconnect (pending receive did not hang)');
    is($obs{failure}, ['pagi.disconnected', $obs{reason}], 'post-EOF receive failed with the recorded reason');

    shutdown_server($server);
};

# =============================================================================
# 3. WebSocket: parked send fails; disconnect reported via receive
# =============================================================================

subtest 'websocket: parked send fails at abrupt disconnect' => sub {
    my %obs = (started => 0, completed => 0);
    my $payload = 'w' x 16384;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" unless $scope->{type} eq 'websocket';

        my $connect = await $receive->();
        $obs{connect_type} = $connect->{type};
        await $send->({ type => 'websocket.accept' });

        for my $n (1 .. 400) {
            $obs{started}++;
            my $ok = eval {
                await $send->({ type => 'websocket.send', bytes => $payload });
                1;
            };
            unless ($ok) {
                my $error = $@;
                $obs{send_failure} = [$error->category, $error->details];
                $obs{reason} = $scope->{'pagi.connection'}->disconnect_reason;
                last;
            }
            $obs{completed}++;
        }

        my $event = await $receive->();
        $obs{disconnect_type} = $event->{type};
        $obs{disconnect_code} = $event->{code};
        $obs{app_completed}   = 1;
        return;
    };

    my $server = start_server($app);
    my $sock   = connect_client($server->port);
    my $key    = 'dGhlIHNhbXBsZSBub25jZQ==';
    syswrite($sock,
          "GET / HTTP/1.1\r\n"
        . "Host: localhost\r\n"
        . "Upgrade: websocket\r\n"
        . "Connection: Upgrade\r\n"
        . "Sec-WebSocket-Key: $key\r\n"
        . "Sec-WebSocket-Version: 13\r\n"
        . "\r\n");

    my $got = '';
    pump_until(sub {
        my $buf;
        my $n = sysread($sock, $buf, 4096);
        $got .= $buf if defined $n && $n > 0;
        return $got =~ /HTTP\/1\.1 101/;
    }, 5);
    like($got, qr/HTTP\/1\.1 101/, 'websocket upgrade succeeded');

    # Stop reading; wait for the flood to park.
    my $parked = 0;
    pump_until(sub {
        return 0 unless $obs{started} == $obs{completed} + 1;
        my ($s, $c) = ($obs{started}, $obs{completed});
        $loop->loop_once(0.2);
        $parked = ($obs{started} == $s && $obs{completed} == $c);
        return $parked;
    }, 8);
    ok($parked, 'a websocket send is parked on backpressure')
        or diag("started=$obs{started} completed=$obs{completed}");

    close($sock);

    ok(pump_until(sub { $obs{app_completed} }, 10),
        'application completed after disconnect (parked send did not hang)');
    is($obs{send_failure}, ['pagi.disconnected', $obs{reason}], 'parked send failed with the scope reason');
    is($obs{disconnect_type}, 'websocket.disconnect',
        'receive reported websocket.disconnect');
    is($obs{disconnect_code}, 1006, 'abnormal closure reports code 1006');

    shutdown_server($server);
};

# =============================================================================
# 4. SSE: parked send fails; disconnect reported via receive
# =============================================================================

subtest 'sse: parked send fails at abrupt disconnect' => sub {
    my %obs = (started => 0, completed => 0);
    my $payload = 's' x 16384;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" unless $scope->{type} eq 'sse';

        await $send->({ type => 'sse.start' });

        for my $n (1 .. 400) {
            $obs{started}++;
            my $ok = eval {
                await $send->({ type => 'sse.send', data => $payload });
                1;
            };
            unless ($ok) {
                my $error = $@;
                $obs{send_failure} = [$error->category, $error->details];
                $obs{reason} = $scope->{'pagi.connection'}->disconnect_reason;
                last;
            }
            $obs{completed}++;
        }

        my $read = $receive->();
        await Future->wait_all($read);
        $obs{failure} = [($read->failure)[1,2]] if $read->is_failed;
        $obs{disconnect_reason} = $scope->{'pagi.connection'}->disconnect_reason;
        $obs{app_completed}     = 1;
        return;
    };

    my $server = start_server($app);
    my $sock   = connect_client($server->port);
    syswrite($sock,
          "GET /events HTTP/1.1\r\n"
        . "Host: localhost\r\n"
        . "Accept: text/event-stream\r\n"
        . "\r\n");

    my $got = '';
    pump_until(sub {
        my $buf;
        my $n = sysread($sock, $buf, 4096);
        $got .= $buf if defined $n && $n > 0;
        return $got =~ /200 OK/;
    }, 5);
    like($got, qr/200 OK/, 'sse stream started');

    my $parked = 0;
    pump_until(sub {
        return 0 unless $obs{started} == $obs{completed} + 1;
        my ($s, $c) = ($obs{started}, $obs{completed});
        $loop->loop_once(0.2);
        $parked = ($obs{started} == $s && $obs{completed} == $c);
        return $parked;
    }, 8);
    ok($parked, 'an sse send is parked on backpressure')
        or diag("started=$obs{started} completed=$obs{completed}");

    close($sock);

    ok(pump_until(sub { $obs{app_completed} }, 10),
        'application completed after disconnect (parked send did not hang)');
    is($obs{send_failure}, ['pagi.disconnected', $obs{reason}], 'parked send failed with the scope reason');
    is($obs{failure}, ['pagi.disconnected', $obs{disconnect_reason}], 'first SSE receive fails after peer loss');
    like($obs{disconnect_reason}, qr/^(client_closed|write_error|read_error|write_timeout)$/,
        'the scope records a standard reason');

    shutdown_server($server);
};

# =============================================================================
# 4. HTTP: a receive after the response is finished resolves, never parks
# =============================================================================
# Www.pod "Disconnected Client": http.disconnect is what a receive() made
# after the response completed gets. Parking it until the transport happens
# to close is wrong on a keep-alive connection, where that could be the next
# request's lifetime away. The h2 twin is t/http2/40's RST_STREAM subtest;
# this is the h1 case, and the client here stays connected throughout.

subtest 'h1 http: receive after a completed response resolves with http.disconnect' => sub {
    my %obs;

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" unless $scope->{type} eq 'http';

        # Drain the request body first; the point of the test is the call
        # made after the RESPONSE is finished, not the one that reads it.
        my $req = await $receive->();
        $req = await $receive->() while $req->{type} eq 'http.request' && $req->{more};

        await $send->({
            type    => 'http.response.start',
            status  => 200,
            headers => [['content-type', 'text/plain'], ['content-length', 2]],
        });
        await $send->({ type => 'http.response.body', body => 'ok', more => 0 });
        $obs{response_done} = 1;

        my $f = $receive->();
        # One loop turn is all a correct server needs; the delay is the
        # failure mode's escape hatch, not the expected path.
        my $ev = await Future->wait_any($f->without_cancel, $loop->delay_future(after => 2));
        $obs{settled}  = $f->is_ready ? 1 : 0;
        $obs{type}     = $f->is_ready && !$f->is_failed ? $f->get->{type} : undef;
        $obs{app_done} = 1;
        return;
    };

    my $server = start_server($app);
    my $sock = connect_client($server->port);
    print $sock "GET / HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n";

    ok(pump_until(sub { $obs{app_done} }, 10), 'application finished');
    is($obs{response_done}, 1, 'the response was fully sent');
    is($obs{settled}, 1, 'the receive resolved instead of parking until close (S7)');
    is($obs{type}, 'http.disconnect', 'it resolved with http.disconnect');

    close($sock);
    shutdown_server($server);
};

for my $kind (qw(http sse)) {
    for my $chunked (0, 1) {
        subtest "$kind POST interrupted during " . ($chunked ? 'chunked' : 'fixed-length') . ' input' => sub {
            my ($prefix, $read, $state, $reason, @failures);
            my $app = async sub {
                my ($scope, $receive) = @_;
                die 'unsupported scope' unless $scope->{type} eq $kind;
                $state = $scope->{'pagi.connection'};
                $prefix = await $receive->();
                $read = $receive->();
                await Future->wait_all($read);
                $reason = await $state->end_future;
                for my $f ($read, $receive->()) {
                    push @failures, $f->is_failed ? [($f->failure)[1,2]] : 'unexpected result';
                }
                return;
            };
            my $server = start_server($app);
            my $sock = connect_client($server->port);
            my $accept = $kind eq 'sse' ? "Accept: text/event-stream\r\n" : '';
            my $body = $chunked ? "Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n"
                                : "Content-Length: 6\r\n\r\nabc";
            syswrite($sock, "POST / HTTP/1.1\r\nHost: localhost\r\n$accept$body");
            ok(pump_until(sub { $read }, 2) && !$read->is_ready, 'reader waiting for remaining bytes');
            close $sock;
            ok(pump_until(sub { @failures == 2 }, 2), 'both reads answered');
            is($prefix, { type => "$kind.request", body => 'abc', more => 1 }, 'earlier bytes still valid');
            is($reason, 'client_closed', 'end_future resolves normally');
            is(\@failures, [ (['pagi.disconnected', $reason]) x 2 ], 'pending and later reads agree');
            shutdown_server($server);
        };
    }
}

done_testing;
