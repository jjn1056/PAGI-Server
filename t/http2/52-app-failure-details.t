use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use IO::Async::Stream;
use Future;
use Future::AsyncAwait;
use FindBin;
use lib "$FindBin::Bin/../lib";
use PAGITest::Diagnostic ();
use lib "$FindBin::Bin/../../lib";
use Socket qw(AF_UNIX SOCK_STREAM);

plan skip_all => "Server integration tests not supported on Windows" if $^O eq 'MSWin32';
BEGIN {
    require PAGI::Server::Protocol::HTTP2;
    PAGI::Server::Protocol::HTTP2->available
        or plan(skip_all => 'HTTP/2 not available (Net::HTTP2::nghttp2 0.014+ required)');
}

# ============================================================
# The HTTP/2 twin of t/88-app-failure-details.t: an application that dies is
# reported with server_error and the error's first line, and the scope's
# connection object settles. HTTP/2 already did most of this; these rows pin
# it against t/88's, so the two transports cannot drift apart on them.
# ============================================================

use PAGI::Server;
use PAGI::Server::Connection;
use PAGI::Server::Protocol::HTTP1;
use PAGI::Server::Protocol::HTTP2;
use Protocol::WebSocket::Frame;

my $loop     = IO::Async::Loop->new;
my $protocol = PAGI::Server::Protocol::HTTP1->new;



# ============================================================
# Helpers -- shape borrowed from t/http2/38-ws-queue-overflow.t
# ============================================================

sub create_h2_connection {
    my (%o) = @_;
    socketpair(my $sock_a, my $sock_b, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
    $sock_a->blocking(0);
    $sock_b->blocking(0);
    my $app    = $o{app} // sub { };
    my $server = PAGI::Server->new(
        app => $app, host => '127.0.0.1', port => 0, quiet => 1, http2 => 1,
        ($o{logger} ? (logger => $o{logger}) : ()),
    );
    $loop->add($server);
    my $stream = IO::Async::Stream->new(
        read_handle => $sock_a, write_handle => $sock_a, on_read => sub { 0 });
    my $conn = PAGI::Server::Connection->new(
        stream => $stream, app => $app, protocol => $protocol, server => $server,
        h2_protocol => $server->{http2_protocol}, alpn_protocol => 'h2',
    );
    $server->add_child($stream);
    $conn->start;
    return ($conn, $stream, $sock_b, $server);
}

sub create_client {
    my (%o) = @_;
    require Net::HTTP2::nghttp2::Session;
    return Net::HTTP2::nghttp2::Session->new_client(callbacks => {
        on_begin_headers   => sub { 0 },
        on_header          => $o{on_header}          // sub { 0 },
        on_frame_recv      => $o{on_frame_recv}      // sub { 0 },
        on_data_chunk_recv => $o{on_data_chunk_recv} // sub { 0 },
        on_stream_close    => $o{on_stream_close}    // sub { 0 },
    });
}

sub complete_h2_handshake {
    my ($client, $client_sock) = @_;
    $loop->loop_once(0.1);
    my $settings = '';
    $client_sock->sysread($settings, 4096);
    $client->send_connection_preface;
    $client_sock->syswrite($client->mem_send);
    $loop->loop_once(0.1);
    $client->mem_recv($settings);
    $loop->loop_once(0.1);
    my $ack = '';
    $client_sock->sysread($ack, 4096);
    $client->mem_recv($ack) if length($ack);
    my $out = $client->mem_send;
    $client_sock->syswrite($out) if length($out);
    $loop->loop_once(0.1);
    my $extra = '';
    $client_sock->sysread($extra, 4096);
    $client->mem_recv($extra) if length($extra);
}

sub exchange_frames {
    my ($client, $client_sock, $rounds) = @_;
    for (1 .. ($rounds // 20)) {
        $loop->loop_once(0.05);
        my $buf = '';
        $client_sock->sysread($buf, 16384);
        $client->mem_recv($buf) if length($buf);
        my $out = $client->mem_send;
        $client_sock->syswrite($out) if length($out);
    }
}

sub submit_ws {
    my ($client, $path) = @_;
    return $client->submit_request(method => 'CONNECT', path => $path,
        scheme => 'https', authority => 'localhost',
        headers => [[':protocol', 'websocket'], ['sec-websocket-version', '13']],
        body => sub { return undef });   # keep the request body open: this is a tunnel
}

sub send_ws_text {
    my ($client, $client_sock, $stream_id, $text) = @_;
    my $frame = Protocol::WebSocket::Frame->new(
        type => 'text', buffer => $text, masked => 1);
    $client->submit_data($stream_id, $frame->to_bytes, 0);
    my $out = $client->mem_send;
    $client_sock->syswrite($out) if length($out);
}

# Every websocket frame the server wrote on this stream, in order.
sub ws_frames {
    my ($raw) = @_;
    my @frames;
    my $parser = Protocol::WebSocket::Frame->new;
    $parser->append($raw);
    while (defined(my $bytes = $parser->next_bytes)) {
        push @frames, { opcode => $parser->opcode, bytes => $bytes };
    }
    return @frames;
}

sub errors_in { return [map { $_->{message} } grep { ($_->{level} // '') eq 'error' } @{$_[0]}] }

# Runs one stream: $submit opens it on the client, $after runs once it is
# open. Returns what the app's connection object reported, the error log
# lines, and the response status.
sub run_h2 {
    my (%o) = @_;
    my (%r, @log, $status);
    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        return if $scope->{type} eq 'lifespan';
        my $cs = $r{cs} = $scope->{'pagi.connection'};
        $cs->on_disconnect(sub { $r{on_disconnect}++ });
        $cs->on_complete(sub { $r{on_complete}++ });
        $r{df} = $cs->disconnect_future;
        await $o{app}->($scope, $receive, $send);
    };
    my ($conn, $io, $sock) = create_h2_connection(app => $app, logger => sub { push @log, $_[0] });
    my $client = create_client(on_header => sub { my ($sid, $n, $v) = @_; $status = $v if $n eq ':status'; 0 });
    complete_h2_handshake($client, $sock);
    my $sid = $o{submit}->($client);
    $sock->syswrite($client->mem_send);
    exchange_frames($client, $sock, 25);
    if ($o{after}) { $o{after}->($client, $sock, $sid); exchange_frames($client, $sock, 25) }
    return { %r, log => errors_in(\@log), status => $status };
}

sub settled_ok {
    my ($r, $reason, $detail, $label) = @_;
    is($r->{cs}->disconnect_reason, $reason, "$label: reason");
    is($r->{cs}->disconnect_detail, $detail, "$label: detail");
    ok(!$r->{cs}->is_connected, "$label: the connection object is not connected");
    is($r->{on_disconnect} // 0, 1, "$label: on_disconnect fired once");
    ok(!$r->{on_complete}, "$label: on_complete did not fire");
    ok($r->{df}->is_ready, "$label: disconnect_future resolved");
}

my $ws   = sub { submit_ws($_[0], '/ws') };
my $sse  = sub { $_[0]->submit_request(method => 'GET', path => '/events', scheme => 'https',
                    authority => 'localhost', headers => [['accept', 'text/event-stream']]) };
my $http = sub { $_[0]->submit_request(method => 'GET', path => '/', scheme => 'https', authority => 'localhost') };
my $dies = sub { die "the handler broke\nsecond line\n" };

subtest 'W1: a WebSocket app that dies after accept' => sub {
    my $r = run_h2(submit => $ws,
        after => sub { my ($client, $sock, $sid) = @_; send_ws_text($client, $sock, $sid, 'hello') },
        app => async sub {
            my ($scope, $receive, $send) = @_;
            await $receive->();
            await $send->({ type => 'websocket.accept' });
            await $receive->();
            $dies->();
        });
    settled_ok($r, 'server_error', 'the handler broke', 'W1');
};

subtest 'W2: a WebSocket app that dies before accepting' => sub {
    my $r = run_h2(submit => $ws, app => async sub { my ($s, $receive) = @_; await $receive->(); $dies->() });
    settled_ok($r, 'server_error', 'the handler broke', 'W2');
    is($r->{status}, 500, 'W2: a 500');
};

subtest 'W3: an SSE app that dies before sse.start' => sub {
    my $r = run_h2(submit => $sse, app => async sub { $dies->() });
    settled_ok($r, 'server_error', 'the handler broke', 'W3');
    is($r->{status}, 500, 'W3: a 500');
};

subtest 'an exception object: its first line, without the location' => sub {
    package Local::Boom { use overload '""' => sub { "boom at x.pl line 3.\n" }, fallback => 1 }
    my $r = run_h2(submit => $ws, app => async sub { my ($s, $receive) = @_; await $receive->(); die bless {}, 'Local::Boom' });
    is($r->{cs}->disconnect_detail, 'boom', 'the detail');
};

subtest 'W4: an unfinished refusal' => sub {
    for my $case ([ WebSocket => 1, $ws ], [ SSE => 0, $sse ]) {
        my ($label, $is_ws, $submit) = @$case;
        for my $then ('returns', 'dies') {
            my $r = run_h2(submit => $submit, app => async sub {
                my ($scope, $receive, $send) = @_;
                await $receive->() if $is_ws;
                await $send->({ type => 'http.response.start', status => 403, headers => [] });
                await $send->({ type => 'http.response.body', body => 'no', more => 1 });
                $dies->() if $then eq 'dies';
                return;
            });
            settled_ok($r, 'server_error',
                $then eq 'dies' ? 'the handler broke' : 'refusal started but never completed', "$label, $then");
            is($r->{status}, 403, "$label, $then: the refusal's own status went out");
        }
    }
};

subtest 'an app that returns leaving the stream open: the words HTTP/1.1 uses' => sub {
    my $r = run_h2(submit => $sse, app => async sub {
        my ($scope, $receive, $send) = @_;
        await $send->({ type => 'sse.start' });
        return;
    });
    settled_ok($r, 'server_error', 'sse.start without sse.close', 'SSE, returned after sse.start');

    $r = run_h2(submit => $ws, app => async sub {
        my ($scope, $receive, $send) = @_;
        await $receive->();
        await $send->({ type => 'websocket.accept' });
        return;
    });
    settled_ok($r, 'server_error', 'accepted socket left without a closing handshake',
        'WebSocket, returned after accept');
};

subtest 'plain HTTP: an app that dies before http.response.start' => sub {
    my $r = run_h2(submit => $http, app => async sub { $dies->() });
    settled_ok($r, 'server_error', 'the handler broke', 'HTTP');
    is($r->{status}, 500, 'a 500');
};

note(Future->isa('Future::XS') ? 'XS' : 'PP');

# nghttp2 may discard frames for a stream the client has already reset.
# Inspect the nine-byte frame headers on the wire, before that filtering.
sub response_frames {
    my ($bytes, $sid) = @_;
    my @frames;
    while (length $bytes) {
        die "Short frame header" if length($bytes) < 9;
        my $len = unpack('N', "\0" . substr($bytes, 0, 3));
        my ($type, $id) = unpack('x3 C x N', $bytes);
        die "Short frame payload" if length($bytes) < 9 + $len;
        push @frames, $type if ($id & 0x7fffffff) == $sid && ($type == 0 || $type == 1 || $type == 3);
        substr($bytes, 0, 9 + $len, '');
    }
    return @frames;
}

sub frame_pump {
    my ($client, $sock, $raw) = @_;
    return sub {
        my ($what, $ready) = @_;
        for (1 .. 200) {
            if (defined fileno $sock) {
                my $out = $client->mem_send;
                $sock->syswrite($out) if length $out;
            }
            $loop->loop_once(0.01);
            if (defined fileno $sock) {
                while ($sock->sysread(my $buf, 65536)) {
                    $$raw .= $buf;
                    $client->mem_recv($buf);
                }
            }
            return if $ready->();
        }
        die "Timed out waiting for $what\n";
    };
}

# Stop inside the wrapper, so we can end the stream while dispatch is
# still awaiting the application. Release the gate only after observing on_end.
sub audit_case {
    my ($submit, $phase, $end, $outcome, @failure) = @_;
    my $gate = Future->new;
    my ($cs, $entered, $app_future, $caught, $received, @log);
    my ($ends, $count) = (0, 0);
    my $original = \&PAGI::Server::_on_request_complete;
    no warnings 'redefine';
    local *PAGI::Server::_on_request_complete = sub { ++$count; goto &$original };

    my $audit = async sub {
        $entered = 1;
        if ($outcome eq 'caught') {
            eval { await $gate };
            $caught = $@;
            return;
        }
        await $gate;
    };
    my $handler = async sub {
        my ($scope, $receive, $send) = @_;
        $cs = $scope->{'pagi.connection'};
        $cs->on_end(sub { ++$ends });
        my $type = $scope->{type};
        if ($phase eq 'receive') {
            my $wrapped_receive = async sub {
                my $event = await $receive->();
                $received = $event->{type};
                await $audit->();
                return $event;
            };
            await $wrapped_receive->();
        } else {
            my $wrapped_send = async sub {
                await $send->($_[0]);
                await $audit->();
            };
            $received = (await $receive->())->{type} if $type eq 'websocket';
            await $wrapped_send->(
                $type eq 'websocket' ? { type => 'websocket.accept' } :
                $type eq 'sse'       ? { type => 'sse.start' } :
                    { type => 'http.response.start', status => 200, headers => [] });
        }
        return;
    };

    my ($sibling_gate, $sibling_cs);
    my $sibling = async sub {
        my ($scope, $receive, $send) = @_;
        $sibling_cs = $scope->{'pagi.connection'};
        await $sibling_gate;
        await $send->({ type => 'http.response.start', status => 200, headers => [] });
        await $send->({ type => 'http.response.body', body => 'ok', more => 0 });
    };
    my $app = sub {
        return Future->done if $_[0]{type} eq 'lifespan';
        return $sibling->(@_) if $sibling_gate;
        return $app_future = $handler->(@_);
    };
    my ($conn, $io, $sock, $server) = create_h2_connection(
        app => $app, logger => sub { push @log, $_[0] });
    my (%status, %body, %closed);
    my $client = create_client(
        on_header          => sub { $status{$_[0]} = $_[2] if $_[1] eq ':status'; 0 },
        on_data_chunk_recv => sub { $body{$_[0]} .= $_[1]; 0 },
        on_stream_close    => sub { $closed{$_[0]} = $_[1]; 0 },
    );
    complete_h2_handshake($client, $sock);
    my $sid = $submit->($client);
    my $raw = '';
    my $pump = frame_pump($client, $sock, \$raw);
    # An empty write completes behind the server's queued frames.
    my $drain = sub {
        my $flushed = $io->write('');
        $pump->('server writes', sub { $flushed->is_ready });
        $flushed->get;
    };
    $pump->('audit', sub { $entered });

    if ($phase eq 'receive' || $submit == $ws) {
        my $expected = $submit == $ws ? 'websocket.connect' : $submit == $sse ? 'sse.request' : 'http.request';
        is($received, $expected, 'received the opening event');
    }
    my $other;
    if ($end eq 'reset' && $outcome eq 'fail') {
        $sibling_gate = Future->new;
        $other = $http->($client);
        $pump->('second request', sub { $sibling_cs });
    }
    my ($reason_at_end, $detail_at_end);
    if ($end ne 'live') {
        if    ($end eq 'reset') { $client->submit_rst_stream($sid, 8) }
        elsif ($end eq 'abort') { $cs->abort('quota') }
        else                    { $sock->close }
        $pump->('scope end', sub { $ends });
        $reason_at_end = $cs->disconnect_reason;
        $detail_at_end = $cs->disconnect_detail;
        if ($end eq 'abort') {
            is($reason_at_end, 'app_abort', 'abort recorded');
            is($detail_at_end, 'quota', 'abort detail');
        } else {
            is($reason_at_end, 'client_closed', 'client disconnect recorded');
        }
        $drain->() if defined fileno $sock;
        is($closed{$sid}, 8, 'abort sent CANCEL') if $end eq 'abort';
        $raw = '';
    }
    ok(!$app_future->is_ready && !$gate->is_ready, 'audit and application still pending');
    $outcome eq 'done' ? $gate->done : $gate->fail("late audit failed\n", @failure);
    $pump->('dispatch', sub { $count && $ends });
    is($count, 1, 'one request accounted for');
    if ($other) {
        ok($sibling_cs->is_connected, 'sibling still connected');
        $sibling_gate->done;
        $pump->('sibling completion', sub { exists $closed{$other} && $count >= 2 });
        is($status{$other}, 200, 'sibling status');
        is($body{$other}, 'ok', 'sibling body');
        is($closed{$other}, 0, 'sibling closed cleanly');
        is($count, 2, 'both requests counted once');
    }
    $drain->() if defined fileno $sock;
    is($ends, 1, 'one terminal notification');
    if ($end eq 'live') {
        is($cs->disconnect_reason, 'server_error', 'application failure ended the stream');
        is($closed{$sid}, 2, 'INTERNAL_ERROR reset');
    } else {
        is($cs->disconnect_reason, $reason_at_end, 'reason unchanged');
        is($cs->disconnect_detail, $detail_at_end, 'detail unchanged');
        if (defined fileno $sock) {
            my @late_frames = response_frames($raw, $sid);
            is(\@late_frames, [], 'no late HEADERS, DATA or RST_STREAM');
        }
    }

    my $errors = errors_in(\@log);
    is([grep { /returned without starting|incomplete response|without ending the scope cleanly/ } @$errors],
        [], 'no missing or incomplete response error');
    if ($outcome eq 'fail') {
        ok($app_future->is_failed, 'outer application failed');
        is(scalar $app_future->failure, "late audit failed\n", 'original error');
        my @reports = grep { /late audit failed/ } @$errors;
        is(scalar @reports, 1, 'one error-level report');
        like($reports[0] // '', qr/HTTP\/2 stream $sid\).*late audit failed/, 'right stream');
    } else {
        is($caught, "late audit failed\n", 'wrapper handled the failure') if $outcome eq 'caught';
        is($app_future->state, 'done', 'application returned normally');
        is($errors, [], 'no application error');
    }
    $io->close_now;
    $sock->close if defined fileno $sock;
    $loop->remove($server);
}

for my $case ([HTTP => $http], [SSE => $sse], [WebSocket => $ws]) {
    my ($label, $submit) = @$case;
    for my $phase (qw(receive send)) {
        subtest "$label $phase audit fails after reset" => sub {
            audit_case($submit, $phase, 'reset', 'fail');
        };
    }
}
subtest 'a broken disconnect category after reset leaves the sibling usable' => sub {
    audit_case($http, 'send', 'reset', 'fail', Local::Broken->new, 'client_closed');
};
subtest 'a broken disconnect reason after reset leaves the sibling usable' => sub {
    audit_case($http, 'send', 'reset', 'fail', 'pagi.disconnected', Local::Broken->new);
};
subtest 'HTTP send audit fails on a live stream' => sub { audit_case($http, 'send', 'live', 'fail') };
subtest 'HTTP returns before start after reset' => sub { audit_case($http, 'receive', 'reset', 'done') };
subtest 'HTTP returns after start after reset' => sub { audit_case($http, 'send', 'reset', 'done') };
subtest 'wrapper handles audit failure after reset' => sub { audit_case($http, 'send', 'reset', 'caught') };
subtest 'cleanup fails after abort' => sub { audit_case($http, 'send', 'abort', 'fail') };
subtest 'cleanup fails after peer socket closes' => sub { audit_case($http, 'send', 'close', 'fail') };

sub bad_diagnostic {
    my ($phase) = @_;
    my ($gate, $sibling_gate) = (Future->new, Future->new);
    my ($cs, $sibling_cs, @log, %status, %body, %closed);
    my ($count, $ends) = (0, 0);
    my $original = \&PAGI::Server::_on_request_complete;
    no warnings 'redefine';
    local *PAGI::Server::_on_request_complete = sub { ++$count; goto &$original };

    my $app = async sub {
        my ($scope, $receive, $send) = @_;
        return if $scope->{type} eq 'lifespan';
        if ($cs) {
            $sibling_cs = $scope->{'pagi.connection'};
            await $sibling_gate;
            await $send->({ type => 'http.response.start', status => 200, headers => [] });
            await $send->({ type => 'http.response.body', body => 'ok', more => 0 });
            return;
        }
        $cs = $scope->{'pagi.connection'};
        $cs->on_end(sub { ++$ends });
        if ($phase eq 'sse') {
            await $send->({ type => 'sse.start' });
        } elsif ($phase ne 'before') {
            await $send->({ type => 'http.response.start', status => 200, headers => [] });
            await $send->({ type => 'http.response.body', body => 'prefix', more => $phase eq 'partial' ? 1 : 0 });
        }
        await $gate;
        die Local::Broken->new;
    };
    my ($conn, $io, $sock, $server) = create_h2_connection(
        app => $app, logger => sub { push @log, $_[0] });
    my $client = create_client(
        on_header          => sub { $status{$_[0]} = $_[2] if $_[1] eq ':status'; 0 },
        on_data_chunk_recv => sub { $body{$_[0]} .= $_[1]; 0 },
        on_stream_close    => sub { $closed{$_[0]} = $_[1]; 0 },
    );
    complete_h2_handshake($client, $sock);
    my $raw = '';
    my $pump = frame_pump($client, $sock, \$raw);
    my $sid = ($phase eq 'sse' ? $sse : $http)->($client);
    $pump->('first request', sub { $cs });
    my $other = $http->($client);
    $pump->('sibling request', sub { $sibling_cs });
    if ($phase eq 'partial' || $phase eq 'complete') {
        $pump->('body', sub { ($body{$sid} // '') eq 'prefix' });
    }
    $gate->done;
    $pump->('dispatch', sub { $count && $ends && exists $closed{$sid} });
    is($ends, 1, 'one terminal notification');
    my $complete = $phase eq 'complete';
    is($cs->disconnect_reason, $complete ? undef : 'server_error');
    is($cs->disconnect_detail, $complete ? undef : '[unprintable Local::Broken]');
    my $expected = $phase eq 'before' ? [500, "Internal Server Error\n", 0]
                 : $phase eq 'sse'    ? [200, '', 2]
                 : [200, 'prefix', $complete ? 0 : 2];
    is([$status{$sid}, $body{$sid} // '', $closed{$sid}], $expected, 'status, body and close code');
    ok($sibling_cs->is_connected, 'sibling still connected');
    $sibling_gate->done;
    $pump->('sibling completion', sub { exists $closed{$other} && $count >= 2 });
    is([$status{$other}, $body{$other}, $closed{$other}], [200, 'ok', 0]);
    is($count, 2, 'both requests counted once');
    is(errors_in(\@log), [match(qr/^PAGI application error .*HTTP\/2 stream $sid\).*:\s*\[unprintable Local::Broken\]$/)],
        'one application error on the right stream');
    $io->close_now;
    $sock->close;
    $loop->remove($server);
}

for my $phase (qw(before partial complete sse)) {
    subtest "a bad diagnostic leaves a sibling usable ($phase)" => sub { bad_diagnostic($phase) };
}

done_testing;
