use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use Net::Async::HTTP;
use Future::AsyncAwait;
use Future;
use FindBin;
use lib "$FindBin::Bin/../lib";

# Bind Future::IO to IO::Async when it is installed, as pagi-server does: the
# example broadcaster sleeps with Future::IO when it can (and without it, does not).
eval { require Future::IO::Impl::IOAsync };

use PAGI::Server;
use PAGI::Server::ConnectionState;

plan skip_all => "Server integration tests not supported on Windows" if $^O eq 'MSWin32';

my $app;
if ($] >= 5.040) {
    $app = do "$FindBin::Bin/../examples/05-sse-broadcaster/app.pl" or die $@ || $!;
}

my $loop = IO::Async::Loop->new;

# Helper to create and start server
sub create_server {
    my ($test_app, %opts) = @_;
    $test_app //= $app;

    my $server = PAGI::Server->new(
        app              => $test_app,
        host             => '127.0.0.1',
        port             => 0,  # Random port
        quiet            => 1,
        shutdown_timeout => 1,  # Fast shutdown for tests
        %opts,
    );

    $loop->add($server);
    $server->listen->get;  # Wait for server to start

    return $server;
}

# Test 1: SSE response has correct Content-Type and events
subtest 'SSE broadcaster streams events' => sub {
    plan skip_all => 'the example uses Perl 5.40' unless $app;
    my $server = create_server();
    my $port = $server->port;

    # Use raw socket to capture SSE response
    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 8 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        # Read response - SSE uses chunked encoding
        $sock->blocking(0);
        my $response = '';
        my $deadline = time + 5;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            if (defined $n && $n > 0) {
                $response .= $buf;
            }
            $loop->loop_once(0.1);
            last if $response =~ /\r\n0\r\n\r\n\z/;
        }
        close $sock;

        like($response, qr/HTTP\/1\.1 200/, 'SSE response is 200 OK');
        like($response, qr/content-type:\s*text\/event-stream/i, 'Content-Type is text/event-stream');
        like($response, qr/cache-control:\s*no-cache/i, 'Cache-Control defaults to no-cache (design 11.4)');
        like($response, qr/^date:\s*\S/im, 'Date header present by default (design 11.4)');
        like($response, qr/event: tick.*data: 1/s, 'First tick event received');
        like($response, qr/event: tick.*data: 2/s, 'Second tick event received');
        like($response, qr/event: done.*data: finished/s, 'Done event received');
        like($response, qr/\r\n0\r\n\r\n\z/, 'sse.close terminated the response');
    }

    $server->shutdown->get;
};

# Test 2: SSE scope type is 'sse'
subtest 'SSE scope type is sse' => sub {
    my $scope_type = '';
    my $pagi;

    my $test_app = async sub  {
        my ($scope, $receive, $send) = @_;
        # Handle lifespan scope
        if ($scope->{type} eq 'lifespan') {
            while (1) {
                my $event = await $receive->();
                if ($event->{type} eq 'lifespan.startup') {
                    await $send->({ type => 'lifespan.startup.complete' });
                }
                elsif ($event->{type} eq 'lifespan.shutdown') {
                    await $send->({ type => 'lifespan.shutdown.complete' });
                    last;
                }
            }
            return;
        }

        $scope_type = $scope->{type};
        $pagi = $scope->{pagi};

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [ [ 'content-type', 'text/event-stream' ] ],
        });

        await $send->({ type => 'sse.send', event => 'test', data => 'done' });
        await $send->({ type => 'sse.close' });
        return;
    };

    my $server = create_server($test_app);
    my $port = $server->port;

    # Use raw socket
    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 3 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        # Wait for response
        $sock->blocking(0);
        my $deadline = time + 3;
        while (time < $deadline) {
            $loop->loop_once(0.1);
        }
        close $sock;

        is($scope_type, 'sse', 'Scope type is sse');
        is($pagi->{version}, '0.7', 'SSE scope uses core PAGI version 0.7');
        is($pagi->{spec_version}, '0.8', 'SSE scope reports spec_version 0.8');
    }

    $server->shutdown->get;
};

# Test 3: SSE multi-line data is formatted correctly
subtest 'SSE multi-line data formatting' => sub {
    my $test_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [ [ 'content-type', 'text/event-stream' ] ],
        });

        await $send->({
            type  => 'sse.send',
            event => 'multiline',
            data  => "line1\nline2\nline3",
        });
        await $send->({ type => 'sse.close' });
        return;
    };

    my $server = create_server($test_app);
    my $port = $server->port;

    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 1 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        $sock->blocking(0);
        my $response = '';
        my $deadline = time + 3;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            if (defined $n && $n > 0) {
                $response .= $buf;
            }
            $loop->loop_once(0.1);
            last if $response =~ /data: line3/;
        }
        close $sock;

        # Multi-line data should be split into multiple data: lines
        like($response, qr/data: line1\ndata: line2\ndata: line3/, 'Multi-line data formatted correctly');
    }

    $server->shutdown->get;
};

# Test 4: SSE disconnect detection
subtest 'SSE disconnect detection' => sub {
    my ($failure, $reason);

    my $test_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';

        # Consume the initial sse.request event (body, even if empty for GET)
        my $req_event = await $receive->();
        # Should be sse.request with empty body for GET

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [ [ 'content-type', 'text/event-stream' ] ],
        });

        # Send one event
        await $send->({ type => 'sse.send', event => 'test', data => 'hello' });

        my $read = $receive->();
        await Future->wait_all($read);
        $failure = [($read->failure)[1,2]] if $read->is_failed;
        $reason = $scope->{'pagi.connection'}->disconnect_reason;
    };

    my $server = create_server($test_app);
    my $port = $server->port;

    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 3 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        # Drain the event so closing the socket signals EOF.
        $sock->blocking(0);
        my $deadline = time + 2;
        my $response = '';
        while (time < $deadline && $response !~ /data: hello/) {
            $loop->loop_once(0.1);
            my $buf;
            $response .= $buf if sysread($sock, $buf, 4096);
        }
        like($response, qr/data: hello/, 'the stream delivered data before the peer left');

        # Close connection abruptly
        close $sock;

        # Wait for disconnect to be detected
        $deadline = time + 2;
        while (!defined($reason) && time < $deadline) {
            $loop->loop_once(0.1);
        }

        is($reason, 'client_closed', 'SSE scope recorded client loss');
        is($failure, ['pagi.disconnected', $reason], 'SSE read failed with the scope reason');
    }

    $server->shutdown->get;
};

# Test 5: SSE chunked encoding is properly terminated
subtest 'SSE chunked encoding properly terminated' => sub {
    my $test_app = async sub  {
        my ($scope, $receive, $send) = @_;

        if ($scope->{type} eq 'http') {
            # Serves the follow-up request that proves the connection survived.
            await $receive->();
            await $send->({
                type    => 'http.response.start',
                status  => 200,
                headers => [ [ 'content-type', 'text/plain' ] ],
            });
            await $send->({ type => 'http.response.body', body => 'AFTER-SSE', more => 0 });
            return;
        }
        die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [ [ 'content-type', 'text/event-stream' ] ],
        });

        await $send->({ type => 'sse.send', event => 'test', data => 'hello' });
        # Explicit sse.close: the scope's one way to end a started stream
        # cleanly (Www.pod 0.6 "Application Left a Response Incomplete", D12,
        # superseded D3 2026-09-09) -- a bare return is now incomplete, not a
        # clean end. sse.close still honors keep-alive (design 11.6), so the
        # chunked terminator this subtest checks for is unaffected.
        await $send->({ type => 'sse.close' });
        return;
    };

    my $server = create_server($test_app);
    my $port = $server->port;

    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 3 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        # Read to the chunked terminator. A clean stream end honors the
        # "Connection: keep-alive" sse.start advertised (design 11.6), so the
        # terminator -- not EOF -- is what ends the SSE response here.
        $sock->blocking(0);
        my $response = '';
        my $deadline = time + 5;
        my $connection_closed = 0;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            if (defined $n && $n > 0) {
                $response .= $buf;
            }
            elsif (defined $n && $n == 0) {
                # EOF - connection closed
                $connection_closed = 1;
                last;
            }
            last if $response =~ /\r\n0\r\n\r\n/;
            $loop->loop_once(0.1);
        }

        # Verify chunked terminator is present (0\r\n\r\n)
        # The response uses chunked encoding, so final chunk should be "0\r\n\r\n"
        like($response, qr/0\r\n\r\n$/, 'Response ends with chunked terminator (0\\r\\n\\r\\n)');
        ok(!$connection_closed, 'Connection stays open after the chunked terminator');

        # ...and is genuinely reusable: the same socket serves a plain request.
        print $sock "GET /after HTTP/1.1\r\nHost: 127.0.0.1:$port\r\n\r\n";
        my $second = '';
        $deadline = time + 5;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            if (defined $n && $n > 0) { $second .= $buf }
            elsif (defined $n && $n == 0) { last }
            last if $second =~ /AFTER-SSE/;
            $loop->loop_once(0.1);
        }
        close $sock;

        like($second, qr{^HTTP/1\.1 200.*AFTER-SSE}s,
            'same socket serves an ordinary request after the terminated SSE stream');
    }

    $server->shutdown->get;
};

# Test 6: SSE id and retry fields
subtest 'SSE id and retry fields' => sub {
    my $test_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [ [ 'content-type', 'text/event-stream' ] ],
        });

        await $send->({
            type  => 'sse.send',
            event => 'update',
            data  => 'test',
            id    => 'msg-123',
            retry => 5000,
        });
        await $send->({ type => 'sse.close' });
        return;
    };

    my $server = create_server($test_app);
    my $port = $server->port;

    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 2 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        $sock->blocking(0);
        my $response = '';
        my $deadline = time + 3;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            if (defined $n && $n > 0) {
                $response .= $buf;
            }
            $loop->loop_once(0.1);
            last if $response =~ /retry:/;
        }
        close $sock;

        like($response, qr/id: msg-123/, 'id field present');
        like($response, qr/retry: 5000/, 'retry field present');
    }

    $server->shutdown->get;
};

# Test 6b: app-supplied Cache-Control/Date are not overridden (design 11.4:
# server supplies these only when the app didn't).
subtest 'SSE app-supplied Cache-Control and Date are preserved' => sub {
    my $test_app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [
                [ 'content-type',  'text/event-stream' ],
                [ 'cache-control', 'private, max-age=30' ],
                [ 'date',          'Tue, 01 Jan 2030 00:00:00 GMT' ],
            ],
        });

        await $send->({ type => 'sse.send', data => 'hello' });
        await $send->({ type => 'sse.close' });
        return;
    };

    my $server = create_server($test_app);
    my $port = $server->port;

    use IO::Socket::INET;
    my $sock = IO::Socket::INET->new(
        PeerAddr => '127.0.0.1',
        PeerPort => $port,
        Proto    => 'tcp',
        Timeout  => 5,
    );

    SKIP: {
        skip "Cannot connect", 4 unless $sock;

        print $sock "GET / HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "\r\n";

        $sock->blocking(0);
        my $response = '';
        my $deadline = time + 3;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            if (defined $n && $n > 0) {
                $response .= $buf;
            }
            $loop->loop_once(0.1);
            last if $response =~ /data: hello/;
        }
        close $sock;

        # Header block only, so the SSE body can't skew the counts below.
        my ($header_block) = $response =~ /\A(.*?)\r\n\r\n/s;
        $header_block //= '';
        my @cache_control_lines = $header_block =~ /^cache-control:.*$/mig;
        my @date_lines          = $header_block =~ /^date:.*$/mig;

        is(scalar(@cache_control_lines), 1, 'exactly one Cache-Control header on the wire');
        like($cache_control_lines[0] // '', qr/private, max-age=30/,
            'app-supplied Cache-Control is preserved, not overridden with no-cache');
        is(scalar(@date_lines), 1, 'exactly one Date header on the wire');
        like($date_lines[0] // '', qr/Tue, 01 Jan 2030 00:00:00 GMT/,
            'app-supplied Date is preserved, not overridden with the server clock');
    }

    $server->shutdown->get;
};

# Test 7: SSE with POST method (for htmx/datastar/fetch-event-source)
subtest 'SSE with POST method' => sub {
    my $scope_type = '';
    my $scope_method = '';
    my $body_received = '';

    my $test_app = async sub {
        my ($scope, $receive, $send) = @_;

        # Handle lifespan scope
        if ($scope->{type} eq 'lifespan') {
            while (1) {
                my $event = await $receive->();
                if ($event->{type} eq 'lifespan.startup') {
                    await $send->({ type => 'lifespan.startup.complete' });
                }
                elsif ($event->{type} eq 'lifespan.shutdown') {
                    await $send->({ type => 'lifespan.shutdown.complete' });
                    last;
                }
            }
            return;
        }

        $scope_type = $scope->{type};
        $scope_method = $scope->{method};

        while (1) {
            my $event = await $receive->();
            die "Incomplete SSE request\n" unless $event->{type} eq 'sse.request';
            $body_received .= $event->{body} // '';
            last unless $event->{more};
        }

        await $send->({
            type    => 'sse.start',
            status  => 200,
            headers => [ [ 'content-type', 'text/event-stream' ] ],
        });

        await $send->({ type => 'sse.send', event => 'echo', data => $body_received });
        await $send->({ type => 'sse.close' });
        return;
    };

    my ($run, $state);
    my $server = create_server(sub {
        $state = $_[0]{'pagi.connection'};
        return $run = $test_app->(@_);
    });
    my $port = $server->port;
    my $body = '{"query": "test data"}';
    for my $interrupt (0, 1) {
        $body_received = '';
        my $sock = IO::Socket::INET->new(
            PeerAddr => '127.0.0.1', PeerPort => $port, Proto => 'tcp', Timeout => 5,
        ) or die "connect: $!";
        print $sock "POST /stream HTTP/1.1\r\n";
        print $sock "Host: 127.0.0.1:$port\r\n";
        print $sock "Accept: text/event-stream\r\n";
        print $sock "Content-Type: application/json\r\n";
        print $sock "Content-Length: " . length($body) . "\r\n\r\n";
        print $sock substr($body, 0, 10);

        my $until = time + 3;
        $loop->loop_once(.01) until length($body_received) >= 10 || time >= $until;
        is($body_received, substr($body, 0, 10), 'the first part arrived before the rest was sent');
        ok(!$run->is_ready, 'the application is waiting for the rest');
        if ($interrupt) {
            close $sock;
            $until = time + 3;
            $loop->loop_once(.01) until $run->is_ready || time >= $until;
            ok($run->is_failed, 'a partial upload failed at the pending receive');
            is([($run->failure)[1,2]], ['pagi.disconnected', 'client_closed'], 'peer loss reached the caller')
                if $run->is_failed;
            ok(!$state->response_started, 'the application never echoed a partial body');
            next;
        }
        print $sock substr($body, 10);

        $sock->blocking(0);
        my $response = '';
        my $deadline = time + 3;
        while (time < $deadline) {
            my $buf;
            my $n = sysread($sock, $buf, 4096);
            $response .= $buf if $n;
            $loop->loop_once(0.1);
            last if $response =~ /data: \Q$body\E/;
        }
        close $sock;

        is($scope_type, 'sse', 'POST request with Accept: text/event-stream gets sse scope');
        is($scope_method, 'POST', 'Method is preserved as POST');
        like($response, qr/HTTP\/1\.1 200/, 'SSE response is 200 OK');
        like($response, qr/data: \Q$body\E/, 'the complete POST body was echoed in the SSE event');
    }

    $server->shutdown->get;
};

subtest 'the broadcaster waits for middleware after the peer leaves' => sub {
    plan skip_all => 'the example uses Perl 5.40' unless $app;
    no warnings qw(redefine once);
    local *Future::IO::sleep = sub { Future->done };
    for my $audit_fails (0, 1) {
        my ($conn, $run, $deferred, @sent, @errors);
        my $audit = Future->new;
        my $server = create_server(sub {
            my ($scope, $receive, $send) = @_;
            $conn = $scope->{'pagi.connection'};
            return $run = $app->($scope, $receive, sub {
                my ($event) = @_;
                push @sent, $event->{data} // $event->{type};
                my $write = $send->($event);
                return $write->then(sub { $audit }) if @sent == 2;
                $deferred = !$write->is_ready if $conn->disconnect_reason;
                return $write;
            });
        }, logger => sub { push @errors, $_[0] if $_[0]{level} eq 'error' });

        my $sock = IO::Socket::INET->new(
            PeerAddr => '127.0.0.1', PeerPort => $server->port, Proto => 'tcp', Timeout => 5,
        ) or die "connect: $!";
        print $sock "GET / HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n";
        $sock->blocking(0);
        my $wire = '';
        my $until = time + 3;
        while (time < $until && $wire !~ /data: 1/) {
            $loop->loop_once(.01);
            my $n = sysread($sock, my $buf, 4096);
            $wire .= $buf if $n;
        }
        like($wire, qr/data: 1/, 'the first tick reached the client before the audit finished');
        close $sock;
        $until = time + 3;
        $loop->loop_once(.01) until $conn->disconnect_reason || time >= $until;
        is($conn->disconnect_reason, 'client_closed', 'the peer left during the audit');
        ok(!$run->is_ready && !$audit->is_ready, 'leaving did not cancel the audit');
        if ($audit_fails) {
            $audit->fail("late audit\n", 'audit', 'storage', 42);
            is(\@sent, ['sse.start', '1'], 'nothing followed the failed audit');
        } else {
            $audit->done;
            ok($deferred && !$run->is_ready, 'the handler awaited the late send');
            is(\@sent, ['sse.start', '1', '2'], 'the next event failed before done or sse.close');
        }
        $until = time + 3;
        $loop->loop_once(.01) until $run->is_ready || time >= $until;
        ok($run->is_failed, 'the failure reached the caller');
        if ($run->is_failed) {
            my (undef, @failure) = $run->failure;
            is(\@failure, $audit_fails ? ['audit', 'storage', 42] : ['pagi.disconnected', 'client_closed'],
                'the original category and details survived');
        }
        $server->shutdown->get;
        $loop->remove($server);
        is(scalar @errors, $audit_fails, 'only the independent audit failure reached the error log');
    }
};

subtest 'a job has independent SSE viewers and owns its own lifetime' => sub {
    plan skip_all => 'the example uses Perl 5.40' if $] < 5.040;
    local @INC = ("$FindBin::Bin/../examples/11-job-runner/lib", @INC);
    require JobRunner::SSE;
    my @removed;
    no warnings qw(redefine once);
    local *JobRunner::SSE::remove_job_subscriber = sub {
        push @removed, $_[1];
        JobRunner::Queue::remove_job_subscriber(@_);
    };
    my $viewer = JobRunner::SSE::handler();
    my $id = JobRunner::Queue::create_job('countdown', {});
    my (@connections, @runs, @seen);
    my $gate = Future->new;
    for my $i (0 .. 2) {
        my $conn = $connections[$i] = PAGI::Server::ConnectionState->new;
        $runs[$i] = $viewer->({type => 'sse', path => "/api/jobs/$id/progress", 'pagi.connection' => $conn},
            sub { die 'unexpected read' }, sub {
                my $event = $_[0]{event} // $_[0]{type};
                push @{$seen[$i]}, $event;
                return $gate if $i == 1 && $event eq 'progress';
                return Future->done;
            });
    }
    $connections[0]->_mark_disconnected('client_closed', undef, 1);
    ok($runs[0]->is_done, 'on_end woke the idle viewer');
    JobRunner::Queue::update_progress($id, 50, 'halfway');
    $connections[1]->_mark_disconnected('client_closed', undef, 1);
    JobRunner::Queue::complete_job($id, {});
    is($seen[0], [qw(sse.start status)], 'the departed viewer received no updates');
    ok(!$runs[1]->is_ready && !$gate->is_ready, 'the interrupted viewer still owns its send');
    is($seen[1], [qw(sse.start status progress)], 'no next event while its send is pending');
    is($seen[2], [qw(sse.start status progress complete sse.close)], 'the other viewer saw the whole job');
    ok($runs[2]->is_done, 'the job ended the subscription');
    is(scalar @removed, 2, 'the idle and finished viewers both unsubscribed');
    $gate->fail("late audit\n", 'audit', 'storage', 42);
    ok($runs[1]->is_failed, 'a late independent failure survived cleanup');
    is([($runs[1]->failure)[1..3]], ['audit', 'storage', 42], 'including every detail') if $runs[1]->is_failed;
    is(scalar @removed, 3, 'the interrupted viewer also unsubscribed after the audit');
    my %released = map { $_ => 1 } @removed;
    is(scalar keys %released, 3, 'each viewer released its own subscription');

    my @refusal;
    my $refused = $viewer->({type => 'sse', path => '/api/jobs/999999/progress'},
        sub { die 'unexpected read' }, sub { push @refusal, $_[0]; Future->done });
    ok($refused->is_done, 'a missing job got a complete response');
    is([map { $_->{type} } @refusal], [qw(http.response.start http.response.body)], 'refusal used HTTP');
    is($refusal[0]{status}, 404, 'the refusal identified a missing job');
};

done_testing;
