use strict;
use warnings;
use Test2::V0;
use Future;
use Future::AsyncAwait;
use IO::Async::Loop;
use IO::Socket::INET;
use File::Temp qw(tempfile);
use Time::HiRes qw(time);
use PAGI::Server;
use PAGI::Server::AsyncFile;

plan skip_all => 'socket tests require Unix' if $^O eq 'MSWin32';

my $loop = IO::Async::Loop->new;
sub pump {
    my ($ready) = @_;
    my $limit = time + 4;
    $loop->loop_once(0.01) until $ready->() || time > $limit;
    return $ready->();
}

# Control only the worker's reply. Keep the real file loop, request, turn
# queue, connection shutdown and peer socket.
sub Local::Worker::call {
    my ($self) = @_;
    ++$self->{reads};
    return $self->{pending};
}

for my $mode (qw(file worker_error fh)) {
    subtest "peer leaves during $mode output" => sub {
        my ($fh, $file) = tempfile(UNLINK => 1);
        truncate $fh, 256 * 1024 or die $!;
        my $gate = Future->new;
        my $worker = bless { pending => $gate }, 'Local::Worker';
        no warnings 'redefine';
        local *PAGI::Server::AsyncFile::_get_function = sub { $worker };
        # Hold the output queue above high water independent of kernel buffer size.
        my $full = 0;
        my $size = PAGI::Server::Connection->can('_get_write_buffer_size');
        local *PAGI::Server::Connection::_get_write_buffer_size = sub {
            return $full ? 65536 : $size->(@_);
        };
        my ($cs, $read, $body, $tail, $late, $done, $sent);
        my $app = async sub {
            my ($scope, $receive, $send) = @_;
            die "unsupported\n" unless $scope->{type} eq 'http';
            $cs = $scope->{'pagi.connection'};
            await $receive->();
            await $send->({type => 'http.response.start', status => 200, headers => [],
                           trailers => 1});
            $read = $receive->();
            # Hold a borrowed handle at the drain, before its first read.
            $full = 1 if $mode eq 'fh';
            $body = $send->({type => 'http.response.body',
                            $mode eq 'fh' ? (fh => $fh) : (file => $file)});
            $tail = $send->({type => 'http.response.trailers', headers => []});
            $sent = $send;
            await Future->wait_all($read, $body, $tail);
            $done = 1;
        };
        my $server = PAGI::Server->new(app => $app, host => '127.0.0.1', port => 0,
            quiet => 1, access_log => undef, write_high_watermark => 4096,
            write_low_watermark => 1024, shutdown_timeout => 1);
        $loop->add($server);
        $server->listen->get;
        my $peer = IO::Socket::INET->new(PeerAddr => '127.0.0.1', PeerPort => $server->port) or die $!;
        syswrite $peer, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        ok pump(sub { defined $tail }), 'output submitted';
        ok !$read->is_ready && !$body->is_ready && !$tail->is_ready, 'both directions parked' or diag join(' ', map $_->state, $read, $body, $tail);
        $read->on_ready(sub { $late = $sent->({type => 'http.response.body', fh => $fh}) });
        $body->on_fail(sub { die "send observer died\n" }) if $mode eq 'fh';
        close $peer;
        ok pump(sub { $read->is_ready }), 'input wakes independently';
        my $reason = $cs->disconnect_reason;
        if ($mode ne 'fh') {
            ok !$body->is_ready && !$gate->is_ready, 'worker still owns the pending read';
            $mode eq 'file' ? $gate->done('byte', 4) : $gate->fail("worker failed\n", 'disk');
            is $worker->{reads}, 1, 'no second chunk submitted';
        }
        ok pump(sub { $done && $late && $late->is_ready }), 'all work including a reentrant send settled';
        for my $op ($read, $tail, $late, $mode eq 'worker_error' ? () : $body) {
            is [$op && $op->is_failed ? ($op->failure)[1,2] : ()],
                ['pagi.disconnected', $reason], 'same recorded failure';
        }
        like scalar $body->failure, qr/worker failed/, 'resource error survives peer loss'
            if $mode eq 'worker_error';
        is tell($fh), 0, 'no borrowed handle consumed';
        $server->shutdown->get;
        $loop->remove($server);
    };
}

done_testing;

