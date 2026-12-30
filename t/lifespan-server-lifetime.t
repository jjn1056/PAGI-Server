use strict;
use warnings;
use Test2::V0;
use IO::Async::Loop;
use IO::Socket::INET;
use Future::AsyncAwait;
use Scalar::Util qw(weaken);
use PAGI::Server;

plan skip_all => 'Requires Unix loopback and signal support' if $^O eq 'MSWin32';

# Keep the loop alive between servers, including after the last removal.
# Replacing the signal watchers with another server can hide a strong capture.
my $loop = IO::Async::Loop->new;
my $busy = IO::Socket::INET->new(
    LocalAddr => '127.0.0.1', LocalPort => 0, Listen => 1, Proto => 'tcp',
) or die "listen: $!";

for my $case (qw(decline complete startup_failed bind_decline bind_started timeout shutdown_timeout)) {
    subtest $case => sub {
        my (@events, @warnings);
        my $app = async sub {
            my ($scope, $receive, $send) = @_;
            return if $case =~ /decline/;
            push @events, (await $receive->())->{type};
            return await Future->new if $case eq 'timeout';
            if ($case eq 'startup_failed') {
                await $send->({type => 'lifespan.startup.failed', message => 'declined startup'});
                return;
            }
            await $send->({type => 'lifespan.startup.complete'});
            push @events, (await $receive->())->{type};
            return await Future->new if $case eq 'shutdown_timeout';
            await $send->({type => 'lifespan.shutdown.complete'});
        };
        my $server = PAGI::Server->new(
            app => $app, host => '127.0.0.1', log_level => 'warn',
            port => $case =~ /^bind/ ? $busy->sockport : 0,
            logger => sub { push @warnings, $_[0]{message} if $_[0]{level} eq 'warn' },
            lifespan_startup_timeout => 0.2, shutdown_timeout => 1,
        );
        $loop->add($server);
        my $ok = eval { $server->listen->get; 1 };
        my $error = $@;
        if ($case =~ /^(?:complete|decline|shutdown_timeout)$/) {
            ok $ok, 'server started' or diag $error;
            $server->shutdown->get;
            is \@events, ['lifespan.startup', 'lifespan.shutdown'], 'startup and shutdown delivered'
                unless $case eq 'decline';
            like join(' ', @warnings), qr/shutdown timed out/i, 'shutdown timeout reported'
                if $case eq 'shutdown_timeout';
        } else {
            ok !$ok, 'listen failed as expected';
            like $error, qr/bind|address already in use/i, 'bind failed' if $case =~ /^bind/;
            like $error, qr/declined startup/, 'startup failure preserved' if $case eq 'startup_failed';
            like $error, qr/timed out/i, 'startup timed out' if $case eq 'timeout';
        }
        $loop->remove($server);
        weaken($server);
        $loop->loop_once(0) for 1..3;
        ok !defined($server), 'loop and lifespan callbacks release server';
    };
}
done_testing;
