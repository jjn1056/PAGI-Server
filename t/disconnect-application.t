use strict;
use warnings;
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

# Identical message text. Only a matching category, reason and scope
# identify an ordinary departure. After the last byte, a fault still matters.
for my $case (
    ['before',  'pagi.disconnected', 'client_closed', 'client_closed', 0],
    ['during',  'pagi.disconnected', 'client_closed', 'client_closed', 0],
    ['before',  'pagi.disconnected', 'client_closed', 'app_abort',     1],
    ['during',  'pagi.disconnected', 'app_abort',     'client_closed', 1],
    ['during',  'audit.failed',      'client_closed', 'client_closed', 1],
    ['before',  'pagi.disconnected', 'app_abort',     'app_abort',     0],
    ['before',  'die',               'client_closed', 'client_closed', 1],
    ['during',  'return',            'client_closed', 'client_closed', 0],
    ['after',   'audit.failed',      'client_closed', undef,           1],
) {
    my ($phase, $category, $detail, $reason, $errors) = @$case;
    subtest join(' ', $phase, $category, $detail, $reason // 'complete') => sub {
        socketpair(my $socket, my $peer, AF_UNIX, SOCK_STREAM, 0) or die $!;
        $_->blocking(0) for $socket, $peer;
        my (@errors, $state, $parked);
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
            return if $category eq 'return';
            die "client_closed\n" if $category eq 'die';
            await Future->fail("client_closed\n", $category, $detail, 42);
        };
        my $server = PAGI::Server->new(app => $app, quiet => 1, logger => sub {
            push @errors, $_[0]{message} if $_[0]{message} =~ /application error/i;
        });
        $loop->add($server);
        my $stream = IO::Async::Stream->new(read_handle => $socket, write_handle => $socket, on_read => sub { 0 });
        my $log = '';
        open my $fh, '>', \$log or die $!;
        my $conn = PAGI::Server::Connection->new(stream => $stream, app => $app, server => $server,
            protocol => $protocol, access_log => $fh,
            _access_log_formatter => PAGI::Server->_compile_access_log_format('%s %B %X'));
        $server->add_child($stream);
        $conn->start;
        syswrite $peer, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        ok pump(sub { $parked }), 'handler running';
        if ($reason) {
            if ($reason eq 'app_abort') { $state->abort('stop') }
            else { close $peer }
        }
        ok pump(sub { !$state->is_connected }), 'terminal';
        $cleanup->done;
        $loop->loop_once(0.001) for 1 .. 5;
        is $state->disconnect_reason, $reason, 'scope outcome preserved';
        is scalar @errors, $errors, 'independent application errors reported once' or diag join(" ", @errors);
        my $status = $phase eq 'before' ? '- 0' : '200 2';
        is $log, "$status " . ($reason // '-') . "\n", 'one record, actual start, bytes and reason';
        $stream->close_now;
        $loop->remove($server);
    };
}
done_testing;
