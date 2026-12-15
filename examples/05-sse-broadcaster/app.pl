use strict;
use warnings;
use Future::AsyncAwait;

# Without Future::IO, send the events back to back.
my $has_timer = eval { require Future::IO; 1 };

async sub app {
    my ($scope, $receive, $send) = @_;

    die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';
    my $conn = $scope->{'pagi.connection'};
    return unless $conn->is_connected;

    await $send->({
        type    => 'sse.start',
        status  => 200,
        headers => [ [ 'content-type', 'text/event-stream' ] ],
    });

    my @events = (
        { event => 'tick', data => '1' },
        { event => 'tick', data => '2' },
        { event => 'done', data => 'finished' },
    );

    for my $msg (@events) {
        return unless $conn->is_connected;
        if ($has_timer) {
            await Future::IO->sleep(1);
            return unless $conn->is_connected;
        }
        await $send->({ type => 'sse.send', %$msg });
    }

    # Only a completed stream gets a close event.
    await $send->({ type => 'sse.close' }) if $conn->is_connected;
}

\&app;  # Return coderef when loaded via do
