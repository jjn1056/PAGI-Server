use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use Net::Async::HTTP;
use Future::AsyncAwait;
use FindBin;
use IO::Socket::INET;
use Future;
use Time::HiRes qw(time);

use PAGI::Server;

plan skip_all => "Server integration tests not supported on Windows" if $^O eq 'MSWin32';

# Step 2: Streaming Responses and Disconnect Handling
# Tests for examples/02-streaming-response/app.pl

my $loop = IO::Async::Loop->new;

# Test 1: Streaming response with multiple chunks
subtest 'Streaming response uses chunked Transfer-Encoding' => sub {
    my $simple_streaming_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported: $scope->{type}" if $scope->{type} ne 'http';

        while (1) {
            my $event = await $receive->();
            last if $event->{type} ne 'http.request';
            last unless $event->{more};
        }

        await $send->({
            type    => 'http.response.start',
            status  => 200,
            headers => [['content-type', 'text/plain']],
        });

        await $send->({ type => 'http.response.body', body => "Chunk 1\n", more => 1 });
        await $send->({ type => 'http.response.body', body => "Chunk 2\n", more => 1 });
        await $send->({ type => 'http.response.body', body => "Chunk 3\n", more => 0 });
    };

    my $server = PAGI::Server->new(
        app   => $simple_streaming_app,
        host  => '127.0.0.1',
        port  => 0,
        quiet => 1,
    );

    $loop->add($server);
    $server->listen->get;

    my $port = $server->port;

    my $http = Net::Async::HTTP->new;
    $loop->add($http);

    my $response = $http->GET("http://127.0.0.1:$port/")->get;

    is($response->code, 200, 'Response status is 200 OK');
    is($response->header('Transfer-Encoding'), 'chunked', 'Response uses chunked Transfer-Encoding');

    my $body = $response->decoded_content;
    like($body, qr/Chunk 1.*Chunk 2.*Chunk 3/s, 'Response body contains all chunks in order');

    $server->shutdown->get;
    $loop->remove($server);
};

# Test 2: Multiple body chunks arrive in order
subtest 'Multiple http.response.body events work correctly' => sub {
    my $streaming_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported: $scope->{type}" if $scope->{type} ne 'http';

        while (1) {
            my $event = await $receive->();
            last if $event->{type} ne 'http.request';
            last unless $event->{more};
        }

        await $send->({
            type    => 'http.response.start',
            status  => 200,
            headers => [['content-type', 'text/plain']],
        });

        await $send->({ type => 'http.response.body', body => "First\n", more => 1 });
        await $send->({ type => 'http.response.body', body => "Second\n", more => 1 });
        await $send->({ type => 'http.response.body', body => "Third\n", more => 0 });
    };

    my $server = PAGI::Server->new(
        app   => $streaming_app,
        host  => '127.0.0.1',
        port  => 0,
        quiet => 1,
    );

    $loop->add($server);
    $server->listen->get;

    my $port = $server->port;

    my $http = Net::Async::HTTP->new;
    $loop->add($http);

    my $response = $http->GET("http://127.0.0.1:$port/")->get;

    is($response->code, 200, 'Response status is 200');
    my $body = $response->decoded_content;
    like($body, qr/First\nSecond\nThird\n/, 'Body contains all chunks in order');

    $server->shutdown->get;
    $loop->remove($server);
};

# Test 3: Streaming without trailers terminates correctly
subtest 'Streaming without trailers terminates correctly' => sub {
    my $no_trailer_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported: $scope->{type}" if $scope->{type} ne 'http';

        while (1) {
            my $event = await $receive->();
            last if $event->{type} ne 'http.request';
            last unless $event->{more};
        }

        await $send->({
            type    => 'http.response.start',
            status  => 200,
            headers => [['content-type', 'text/plain']],
        });

        await $send->({ type => 'http.response.body', body => "Data 1\n", more => 1 });
        await $send->({ type => 'http.response.body', body => "Data 2\n", more => 0 });
    };

    my $server = PAGI::Server->new(
        app   => $no_trailer_app,
        host  => '127.0.0.1',
        port  => 0,
        quiet => 1,
    );

    $loop->add($server);
    $server->listen->get;

    my $port = $server->port;

    my $http = Net::Async::HTTP->new;
    $loop->add($http);

    my $response = $http->GET("http://127.0.0.1:$port/")->get;

    is($response->code, 200, 'Response status is 200');
    is($response->header('Transfer-Encoding'), 'chunked', 'Response uses chunked encoding');
    my $body = $response->decoded_content;
    like($body, qr/Data 1\nData 2\n/, 'Body contains all data');

    $server->shutdown->get;
    $loop->remove($server);
};

# Test 4: Streaming with trailers (verify body content)
# Note: Net::Async::HTTP doesn't easily expose trailers, but we verify the body
# Trailers are verified manually with: curl -s -D - http://localhost:5000/
subtest 'Streaming with trailers - body content correct' => sub {
    my $trailer_app = async sub  {
        my ($scope, $receive, $send) = @_;
        die "Unsupported: $scope->{type}" if $scope->{type} ne 'http';

        while (1) {
            my $event = await $receive->();
            last if $event->{type} ne 'http.request';
            last unless $event->{more};
        }

        await $send->({
            type     => 'http.response.start',
            status   => 200,
            headers  => [['content-type', 'text/plain']],
            trailers => 1,
        });

        await $send->({ type => 'http.response.body', body => "Body content\n", more => 0 });

        await $send->({
            type    => 'http.response.trailers',
            headers => [['x-test-trailer', 'trailer-value']],
        });
    };

    my $server = PAGI::Server->new(
        app   => $trailer_app,
        host  => '127.0.0.1',
        port  => 0,
        quiet => 1,
    );

    $loop->add($server);
    $server->listen->get;

    my $port = $server->port;

    my $http = Net::Async::HTTP->new;
    $loop->add($http);

    my $response = $http->GET("http://127.0.0.1:$port/")->get;

    is($response->code, 200, 'Response status is 200');
    is($response->header('Transfer-Encoding'), 'chunked', 'Response uses chunked encoding');
    my $body = $response->decoded_content;
    like($body, qr/Body content/, 'Body content is correct');

    $server->shutdown->get;
    $loop->remove($server);
};

# Run the example on a socket. A controlled timer lets the client leave
# between writes without depending on how fast the loop processes its EOF.
subtest 'streaming example awaits the first affected send' => sub {
    plan skip_all => 'the example uses Perl 5.40' if $] < 5.040;
    plan skip_all => 'the example uses Future::IO' unless eval { require Future::IO; 1 };
    my $example = do "$FindBin::Bin/../examples/02-streaming-response/app.pl" or die $@ || $!;
    for my $leave (0, 1) {
        my $pause = $leave ? Future->new : Future->done;
        no warnings qw(redefine once);
        local *Future::IO::sleep = sub { $pause };
        my (@events, @warnings, $run, $late, $deferred, $state);
        local $SIG{__WARN__} = sub { push @warnings, @_ };
        my $record = sub {
            my ($scope, $receive, $send) = @_;
            $state = $scope->{'pagi.connection'};
            return $run = $example->($scope, $receive, sub {
                my ($event) = @_;
                push @events, $event;
                my $sent = $send->($event);
                if ($state->disconnect_reason) {
                    $late = $sent;
                    $deferred = !$sent->is_ready;
                }
                return $sent;
            });
        };
        my $server = PAGI::Server->new(
            app => $record, host => '127.0.0.1', port => 0, quiet => 1, access_log => undef,
        );
        $loop->add($server);
        $server->listen->get;
        my $sock = IO::Socket::INET->new(
            PeerAddr => '127.0.0.1', PeerPort => $server->port, Proto => 'tcp', Timeout => 5,
        ) or die "connect: $!";
        print $sock "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        $sock->blocking(0);
        my $wire = '';
        my $target = $leave ? qr/Chunk 1/ : qr/x-stream-complete: 1/i;
        my $deadline = time + 3;
        while ($wire !~ $target && time < $deadline) {
            $loop->loop_once(.01);
            my $n = sysread($sock, my $buf, 4096);
            $wire .= $buf if $n;
        }
        like($wire, qr/HTTP\/1\.1 200/, 'the response started');
        like($wire, $target, 'the client received the expected bytes');
        close $sock;

        if ($leave) {
            $deadline = time + 3;
            $loop->loop_once(.01) until @warnings || time >= $deadline;
            is($state->disconnect_reason, 'client_closed', 'the server recorded the departure');
            like($warnings[0], qr/Client left early: client_closed/, 'the example reported it during the pause');
            ok(!$pause->is_ready && !$run->is_ready, 'the handler still owns its timer');
            $pause->done;
            ok($late && $deferred, 'the next write returned a pending Future');
            $deadline = time + 3;
            $loop->loop_once(.01) until $run->is_ready || time >= $deadline;
            ok($run->is_failed, 'the interrupted write failed the application');
            is([($run->failure)[1,2]], ['pagi.disconnected', 'client_closed'], 'the failure reached the caller')
                if $run->is_failed;
            is([map { $_->{body} // $_->{type} } @events],
                ['http.response.start', "Chunk 1\n", "Chunk 2\n"], 'no third chunk or trailers');
        } else {
            ok($run->is_done, 'the full stream completed');
            is([map { $_->{more} } grep { $_->{type} eq 'http.response.body' } @events],
                [1, 1, 0], 'the last data chunk ends the body');
            is($events[-1]{type}, 'http.response.trailers', 'the trailer follows the final data');
            is(\@warnings, [], 'the complete response is quiet');
        }
        $server->shutdown->get;
        $loop->remove($server);
    }
};

# A response body is either inline events or one opaque event, never both
# (PAGI::Spec::Www, "Payload kinds do not mix within a response"). The
# validator is shared across every send path; this proves the rejection over
# HTTP/1.1 end to end, where t/http2/28-file-fh.t proves it over HTTP/2.
subtest 'a file body after inline chunks is rejected over HTTP/1.1' => sub {
    my $captured_error;

    my $mixing_app = async sub {
        my ($scope, $receive, $send) = @_;
        die "Unsupported: $scope->{type}" if $scope->{type} ne 'http';

        while (1) {
            my $event = await $receive->();
            last if $event->{type} ne 'http.request';
            last unless $event->{more};
        }

        await $send->({
            type    => 'http.response.start',
            status  => 200,
            headers => [['content-type', 'text/plain']],
        });
        await $send->({ type => 'http.response.body', body => 'inline;', more => 1 });

        # Delegating the rest is now a programming error: an intermediary that
        # had begun transforming these bytes could not transform what the
        # server streams on the application's behalf.
        $captured_error = do {
            local $@;
            eval { await $send->({ type => 'http.response.body', file => '/etc/hosts' }) };
            $@;
        };

        # The failed send delivered no bytes and left the sequence untouched,
        # so the application may still finish inline.
        await $send->({ type => 'http.response.body', body => 'recovered', more => 0 });
    };

    my $server = PAGI::Server->new(
        app   => $mixing_app,
        host  => '127.0.0.1',
        port  => 0,
        quiet => 1,
    );

    $loop->add($server);
    $server->listen->get;

    my $http = Net::Async::HTTP->new;
    $loop->add($http);
    my $response = $http->GET("http://127.0.0.1:" . $server->port . "/")->get;

    like($captured_error, qr/after inline body bytes/,
        'the file send failed with the mixing error');
    is($response->code, 200, 'the response the application started still stands');
    is($response->decoded_content, 'inline;recovered',
        'the delivered chunk stands and the application recovered inline');

    $server->shutdown->get;
    $loop->remove($server);
};

done_testing;
