use strict;
use warnings;
use FindBin;
use lib "$FindBin::Bin/lib";
use PAGITest::Diagnostic ();
use Test2::V0;
use Future;
use Future::AsyncAwait;
use IO::Async::Loop;
use IO::Async::Stream;
use Socket qw(AF_UNIX SOCK_STREAM);
use PAGI::Server;
use PAGI::Server::Connection;
use PAGI::Server::Protocol::HTTP1;

plan skip_all => 'socketpair requires Unix' if $^O eq 'MSWin32';
my $loop = IO::Async::Loop->new;
my $protocol = PAGI::Server::Protocol::HTTP1->new;

sub pump {
    my ($until) = @_;
    for (1 .. 100) {
        return 1 if $until->();
        $loop->loop_once(0.01);
    }
    return 0;
}

sub open_request {
    my ($app, $errors, %options) = @_;
    socketpair(my $socket, my $peer, AF_UNIX, SOCK_STREAM, 0) or die $!;
    $_->blocking(0) for $socket, $peer;
    my $warnings = delete $options{warnings};
    my $server = PAGI::Server->new(app => $app, log_level => 'warn', logger => sub {
        push @$warnings, $_[0]{message} if $warnings && $_[0]{level} eq 'warn';
        push @$errors, $_[0]{message} if $_[0]{message} =~ /application error/i;
    });
    $loop->add($server);
    my $stream = IO::Async::Stream->new(read_handle => $socket, write_handle => $socket, on_read => sub { 0 });
    my $log = '';
    open my $fh, '>', \$log or die $!;
    my $conn = PAGI::Server::Connection->new(stream => $stream, app => $app, server => $server,
        protocol => $protocol, access_log => $fh, %options,
        _access_log_formatter => PAGI::Server->_compile_access_log_format('%s %B %X'));
    $server->add_child($stream);
    $conn->start;
    return ($server, $conn, $peer, \$log);
}

# Identical message text. Only a matching category, reason and scope
# identify an ordinary departure. After the last byte, a fault still matters.
for my $case (
    ['before',  'pagi.disconnected', 'client_closed', 'client_closed', 0],
    ['during',  'pagi.disconnected', 'client_closed', 'client_closed', 0],
    ['before',  'pagi.disconnected', 'client_closed', 'app_abort',     1],
    ['during',  'pagi.disconnected', 'app_abort',     'client_closed', 1],
    ['during',  'audit.failed',      'client_closed', 'client_closed', 1],
    ['before',  'pagi.disconnected', 'app_abort',     'app_abort',     0],
    ['during',  'broken',            'client_closed', 'client_closed', 1],
    ['before',  'die',               'client_closed', 'client_closed', 1],
    ['during',  'return',            'client_closed', 'client_closed', 0],
    ['after',   'audit.failed',      'client_closed', undef,           1],
) {
    my ($phase, $category, $detail, $reason, $errors) = @$case;
    subtest join(' ', $phase, $category, $detail, $reason // 'complete') => sub {
        my (@errors, @warnings, $state, $parked);
        my $cleanup = Future->new;
        my $app = async sub {
            my ($scope, $receive, $send) = @_;
            $state = $scope->{'pagi.connection'};
            await $receive->();
            if ($phase ne 'before') {
                await $send->({type => 'http.response.start', status => 200, headers => []});
                await $send->({type => 'http.response.body', body => 'ok', more => $phase eq 'during' ? 1 : 0});
            }
            $parked = 1;
            await $cleanup;
            die Local::Broken->new if $category eq 'broken';
            return if $category eq 'return';
            die "client_closed\n" if $category eq 'die';
            await Future->fail("client_closed\n", $category, $detail, 42);
        };
        my ($server, $conn, $peer, $log) = open_request($app, \@errors, warnings => \@warnings);
        syswrite $peer, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        ok pump(sub { $parked }), 'handler running';
        if ($reason) {
            if ($reason eq 'app_abort') { $state->abort('stop') }
            else { close $peer }
        }
        ok pump(sub { !$state->is_connected }), 'terminal';
        my $original_detail = $state->disconnect_detail;
        $cleanup->done;
        $loop->loop_once(0.001) for 1 .. 5;
        is $state->disconnect_reason, $reason, 'scope outcome preserved';
        is $state->disconnect_detail, $original_detail, 'original disconnect detail preserved';
        my $warn = $category eq 'pagi.disconnected' && $detail eq 'app_abort' && !$errors;
        is \@warnings, $warn ? ['PAGI http I/O interrupted: app_abort'] : [], 'only matching non-client departures warn';
        is \@errors, ['PAGI application error after scope end (http): [unprintable Local::Broken]']
            if $category eq 'broken';
        is scalar @errors, $errors, 'independent application errors reported once' or diag join(" ", @errors);
        my $status = $phase eq 'before' ? '- 0' : '200 2';
        is $$log, "$status " . ($reason // '-') . "\n", 'one record, actual start, bytes and reason';
        $conn->{stream}->close_now;
        $loop->remove($server);
    };
}

for my $fault (0, 1) {
    subtest 'accepted WebSocket left open on ' . ($fault ? 'failure' : 'return') => sub {
        my $app = async sub {
            my ($scope, $receive, $send) = @_;
            await $receive->();
            await $send->({type => 'websocket.accept'});
            die "handler failed\n" if $fault;
        };
        my ($server, $conn, $peer, $log) = open_request($app, []);
        syswrite $peer, "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                      . "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                      . "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
        ok pump(sub { $conn->{closed} }), 'handler exited';
        is $$log, "101 0 server_error\n", 'the upgrade and interruption share one access record';
        $loop->remove($server);
    };
}

for my $case (['protocol_error', "X\r\n", 400], ['body_too_large', "4\r\nabcd\r\n", 413]) {
    my ($reason, $chunk, $status) = @$case;
    for my $output (qw(none inline fh)) {
        subtest "$reason during $output output" => sub {
            my ($read, $write, $blocked);
            my $payload = 'must not be read';
            open my $fh, '<', \$payload or die $!;
            my $app = async sub {
                my ($scope, $receive, $send) = @_;
                if ($output ne 'none') {
                    await $send->({type => 'http.response.start', status => 200, headers => []});
                    await $send->({type => 'http.response.body', body => 'progress', more => 1})
                        if $output eq 'inline';
                    $write = $send->({type => 'http.response.body',
                        $output eq 'fh' ? (fh => $fh) : (body => $payload)});
                    $blocked = !$write->is_ready;
                }
                $read = $receive->();
                await Future->wait_all($read, $write // ());
            };
            my ($server, $conn, $peer, $log) = open_request($app, [],
                max_body_size => 3, write_high_watermark => 8, write_low_watermark => 4);
            # An fh cannot follow an inline body. Hold it before its first read.
            my $size = $conn->can('_get_write_buffer_size');
            no warnings 'redefine';
            local *PAGI::Server::Connection::_get_write_buffer_size = sub {
                $output eq 'fh' ? 8 : $size->(@_);
            };
            syswrite $peer, "POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n$chunk";
            my $wire = '';
            ok pump(sub {
                my $n = sysread $peer, my $bytes, 4096;
                $wire .= $bytes if $n;
                return defined $n && !$n;
            }), 'server closed the stream';
            for my $op ($read, $write // ()) {
                is [$op && $op->is_failed ? ($op->failure)[1,2] : ()],
                    ['pagi.disconnected', $reason], 'same failure in both directions';
            }
            if ($output eq 'none') {
                like $wire, qr{^HTTP/1\.1 $status }, 'server supplied the error response';
                is $$log, "$status 0 $reason\n", 'access log includes the status';
            } else {
                ok $blocked, 'terminal output was waiting for drain';
                is tell($fh), 0, 'borrowed handle untouched';
                is $wire, '', 'no bytes written after failure' if $output eq 'fh';
                like $wire, qr{\AHTTP/1\.1 200 .*?\r\n\r\n8\r\nprogress\r\n\z}s,
                    'only the first chunk went out' if $output eq 'inline';
            }
            $loop->remove($server);
        };
    }
}
subtest 'a synchronous throw needs no boolean overload' => sub {
    my @errors;
    my ($server, $conn, $peer) = open_request(sub { die Local::SyncBroken->new }, \@errors);
    syswrite $peer, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
    my $wire = '';
    ok pump(sub {
        my $n = sysread $peer, my $bytes, 4096;
        $wire .= $bytes if $n;
        return defined $n && !$n;
    }), 'response ended';
    like $wire, qr{^HTTP/1\.1 500\b};
    is \@errors, ['PAGI application error: [unprintable Local::SyncBroken]'];
    $loop->remove($server);
};

done_testing;
