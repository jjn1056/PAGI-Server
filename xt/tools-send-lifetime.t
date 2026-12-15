# Checkout integration only. Run from PAGI-Server with
# prove -I../PAGI/lib -I../PAGI-Tools-rebuild/lib -lv xt/tools-send-lifetime.t
use v5.24;
use warnings;
use Test2::V0;
use FindBin;
use IO::Async::Loop;
use IO::Socket::INET;
use Protocol::WebSocket::Frame;
use Socket qw(SO_RCVBUF);
use Time::HiRes qw(time);
use Future::IO;
use Future;
use Future::AsyncAwait;
use PAGI::Server;
use PAGI::Response::Stream;
use PAGI::App::Endpoint::SSE;
use PAGI::App::Endpoint::WebSocket;

plan skip_all => 'Loopback integration requires Unix' if $^O eq 'MSWin32';

my $loop = IO::Async::Loop->new;
my %request = (
    http      => "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
    sse       => "GET /events HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n",
    websocket => "GET /socket HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
        . "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
        . "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    upload    => "POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n3\n\r\n",
);

sub wait_for {
    my ($condition, $label) = @_;
    my $deadline = time + 5;
    until ($condition->()) {
        die "timeout waiting for $label\n" if time >= $deadline;
        $loop->loop_once(0.01);
    }
    pass($label);
}

sub read_until {
    my ($peer, $pattern, $label) = @_;
    my $wire = '';
    wait_for(sub {
        sysread($peer, $wire, 8192, length $wire);
        return $wire =~ $pattern;
    }, $label);
    return $wire;
}

# Observe application completion separately from transport shutdown. Always
# tear down our own listener even if the peer or the application stalls.
sub with_peer {
    my ($route, $run, $check) = @_;
    my $type = $route eq 'upload' ? 'http' : $route;
    my $obs = { events => [], closed => [] };
    my $server = PAGI::Server->new(
        host => '127.0.0.1', port => 0, quiet => 1, access_log => undef,
        shutdown_timeout => 1, logger => sub {},
        write_high_watermark => 8192, write_low_watermark => 2048,
        app => sub {
            my ($scope, $receive, $send) = @_;
            die "unsupported scope\n" unless $scope->{type} eq $type;
            $scope->{'pagi.connection'}->on_end(sub { $obs->{ended} = 1 });
            my $record = sub {
                push @{$obs->{events}}, $_[0]{type};
                return $send->(@_);
            };
            return $obs->{app} = $run->($obs, $scope, $receive, $record);
        },
    );
    $loop->add($server);
    my $ok = eval {
        $server->listen->get;
        my $peer = IO::Socket::INET->new(
            PeerAddr => '127.0.0.1', PeerPort => $server->port, Proto => 'tcp', Timeout => 2,
        ) or die "connect: $!";
        $peer->sockopt(SO_RCVBUF, 4096);
        print {$peer} $request{$route} or die "request: $!";
        $peer->blocking(0);
        $check->($peer, $obs);
        1;
    };
    my $error = $@;
    $server->shutdown->get;
    $loop->remove($server);
    die $error unless $ok;
}

{
    package Local::Body;
    use Future::AsyncAwait;
    async sub produce {
        my ($self, $writer) = @_;
        await $writer->pipe_from($self);
        await $self->{required} if $self->{required};
    }
    sub next_chunk {
        my ($self) = @_;
        return $self->{read}->(++$self->{pulls});
    }
    sub close { push @{$_[0]{closed}}, $_[1]; return Future->done }
}

{
    package Local::Events;
    use parent -norequire, 'PAGI::App::Endpoint::SSE';
    use Future::AsyncAwait;
    async sub on_connect {
        my ($self, $sse) = @_;
        await $sse->start;
        await $sse->send_event(data => 'hello');
    }
    sub on_disconnect { push @{$_[0]{closed}}, 'sse'; return Future->done }
}

{
    package Local::Echo;
    use parent -norequire, 'PAGI::App::Endpoint::WebSocket';
    sub on_receive { $_[1]->send_text($_[2]) }
    sub on_disconnect { push @{$_[0]{closed}}, 'websocket'; return Future->done }
}

async sub raw_http {
    my ($obs, $send) = @_;
    my $ok = eval {
        await $send->({ type => 'http.response.start', status => 200, headers => [] });
        await $send->({ type => 'http.response.body', body => 'hello', more => 1 });
        1;
    };
    my $error = $@;
    push @{$obs->{closed}}, 'raw';
    die $error unless $ok;
}

my %events = (
    http      => [qw(http.response.start http.response.body)],
    sse       => [qw(sse.start sse.send)],
    websocket => [qw(websocket.accept websocket.send)],
);
my %payload = (
    http      => qr/\r\n5\r\nhello\r\n/,
    sse       => qr/data: ?hello\r?\n\r?\n/,
    websocket => qr/\x81\x05hello/,
);

for my $case (qw(http raw sse websocket)) {
    my $type = $case eq 'raw' ? 'http' : $case;
    for my $result (qw(failure success)) {
        subtest "$case peer reads data then leaves before audit $result" => sub {
            my $audit = Future->new;
            with_peer($type, sub {
                my ($obs, $scope, $receive, $send) = @_;
                my $wrapped = async sub {
                    my ($event) = @_;
                    await $send->($event);
                    if ($event->{type} eq $events{$type}[1]) {
                        die "expected streaming data\n" if $type eq 'http' && !$event->{more};
                        $obs->{entered} = 1;
                        await $audit;
                    }
                };
                return raw_http($obs, $wrapped) if $case eq 'raw';
                my $handler;
                if ($case eq 'http') {
                    my $body = bless {
                        closed => $obs->{closed},
                        read => sub { Future->done($_[0] == 1 ? 'hello' : undef) },
                    }, 'Local::Body';
                    $obs->{body} = $body;
                    $handler = PAGI::Response::Stream->new(body => $body);
                }
                else {
                    my $class = $case eq 'sse' ? 'Local::Events' : 'Local::Echo';
                    $handler = bless { closed => $obs->{closed} }, $class;
                }
                return $handler->call($scope, $receive, $wrapped);
            }, sub {
                my ($peer, $obs) = @_;
                if ($type eq 'websocket') {
                    read_until($peer, qr/HTTP\/1\.1 101 .*?\r\n\r\n/s, 'WebSocket accepted');
                    my $frame = Protocol::WebSocket::Frame->new(buffer => 'hello', masked => 1);
                    syswrite($peer, $frame->to_bytes) or die "frame: $!";
                }
                read_until($peer, $payload{$type}, 'peer read the data');
                wait_for(sub { $obs->{entered} }, 'middleware awaiting audit');
                close $peer;
                wait_for(sub { $obs->{ended} }, 'scope ended');
                my $app = $obs->{app};
                ok !$audit->is_ready && !$app->is_ready, 'application still owns the audit';
                is $obs->{closed}, [], 'no cleanup while auditing';
                is $obs->{body}{pulls}, 1, 'no second pull' if $case eq 'http';
                my $fail = $result eq 'failure';
                unless ($audit->is_ready) {
                    $fail ? $audit->fail("audit failed\n") : $audit->done;
                }
                wait_for(sub { $app->is_ready }, 'application settled');
                is $app->is_failed ? scalar $app->failure : $app->state,
                    $fail ? "audit failed\n" : 'done', 'full send outcome reached caller';
                my $expected = $case eq 'http' ? ($fail ? 'failed' : 'disconnected') : $case;
                is $obs->{closed}, [$expected], 'one cleanup after settlement of send';
                is $obs->{events}, $events{$type}, 'no later event';
            });
        };
    }
}

for my $chunks (0, 1) {
    subtest "HTTP disconnect while idle after $chunks chunks" => sub {
        my ($read, $required) = (Future->new, Future->new);
        my $pulls;
        with_peer(http => sub {
            my ($obs, @args) = @_;
            my $body = bless {
                closed => $obs->{closed}, required => $required,
                read => sub {
                    $pulls = shift;
                    return $pulls <= $chunks ? Future->done('hello') : $read;
                },
            }, 'Local::Body';
            return PAGI::Response::Stream->new(body => $body)->call(@args);
        }, sub {
            my ($peer, $obs) = @_;
            read_until($peer, $payload{http}, 'peer got the first chunk') if $chunks;
            wait_for(sub { $pulls && $pulls == $chunks + 1 }, 'producer parked on next read');
            close $peer;
            wait_for(sub { $obs->{ended} && $read->is_cancelled }, 'idle read cancelled at scope end');
            ok !$required->is_ready && !$obs->{app}->is_ready, 'required work still pending';
            is $obs->{closed}, [], 'cleanup waits for required work';
            $required->done unless $required->is_ready;
            wait_for(sub { $obs->{app}->is_ready }, 'application finished');
            ok $obs->{app}->is_done;
            is $obs->{closed}, ['disconnected'], 'closed exactly once';
            is $obs->{events}, $chunks ? $events{http} : [], 'no fallback or final event';
        });
    };
}

subtest 'HTTP pipe holds off the next read under real socket backpressure' => sub {
    my ($pending, $body, $pulls, $since);
    with_peer(http => sub {
        my ($obs, $scope, $receive, $send) = @_;
        $body = bless {
            closed => $obs->{closed}, read => sub { Future->done('x' x 65536) },
        }, 'Local::Body';
        my $watch = sub {
            my $f = $send->(@_);
            if ($_[0]{more}) {
                ($pending, $pulls, $since) = ($f, $body->{pulls}, time);
            }
            return $f;
        };
        return PAGI::Response::Stream->new(body => $body)->call($scope, $receive, $watch);
    }, sub {
        my ($peer, $obs) = @_;
        # Leave the receive buffer full until a bare send stays blocked.
        wait_for(sub { $pending && !$pending->is_ready && time - $since > 0.3 }, 'send blocked');
        is $body->{pulls}, $pulls, 'no speculative pull while blocked';
        close $peer;
        wait_for(sub { $obs->{ended} && $obs->{app}->is_ready }, 'application released');
        ok $pending->is_done && $obs->{app}->is_done;
        is $body->{pulls}, $pulls, 'no further pull after disconnect';
        is $obs->{closed}, ['disconnected'];
    });
};

# Use the published upload handler. Control only its interval so the test
# can put a tick between middleware receiving 3 and the application seeing it.
{
    package Local::Upload;
    our $handler = do "$FindBin::Bin/../../PAGI/examples/20-streaming-echo/app.pl" or die $@ || $!;
}
for my $result (qw(success failure)) {
    subtest "HTTP receive middleware delayed across a tick ($result)" => sub {
        my ($held, $reads, @timers);
        my $audit = Future->new;
        my $sleep = Future::IO->can('sleep');
        no warnings 'redefine';
        local *Future::IO::sleep = sub {
            return $sleep->(@_) unless caller eq 'Local::Upload';
            push @timers, Future->new;
            return $timers[-1];
        };
        with_peer(upload => sub {
            my ($obs, $scope, $receive, $send) = @_;
            my $wrapped = async sub {
                ++$reads;
                my $event = await $receive->();
                if (($event->{body} // '') eq "3\n") {
                    $held = 1;
                    await $audit;
                }
                return $event;
            };
            return $Local::Upload::handler->($scope, $wrapped, $send);
        }, sub {
            my ($peer, $obs) = @_;
            wait_for(sub { $held && @timers }, 'middleware holds first chunk');
            $timers[0]->done;
            read_until($peer, qr/tick 1: 0 numbers so far\n/, 'tick reached the peer');
            ok !$audit->is_ready, 'tick left the receive intact';
            is $reads, 1, 'no second receive';
            syswrite($peer, "2\r\n4\n\r\n0\r\n\r\n") or die "upload: $!";
            my $app = $obs->{app};
            if ($result eq 'failure') {
                $audit->fail("receive audit failed\n") unless $audit->is_ready;
                wait_for(sub { $app->is_ready }, 'receive failure reached caller');
                is $app->is_failed ? scalar $app->failure : $app->state, "receive audit failed\n";
                is $obs->{events}, $events{http}, 'no further send';
            }
            else {
                $audit->done unless $audit->is_ready;
                my $wire = read_until($peer, qr/done: 2 numbers, total 7\n/, 'peer saw final total 7');
                is [ $wire =~ /got (\d+), total \d+/g ], [3, 4], 'each number once, in order';
                wait_for(sub { $app->is_ready }, 'application returned after final send');
                ok $app->is_done;
            }
            ok $timers[-1]->is_cancelled, 'remaining timer released';
        });
    };
}

done_testing;
