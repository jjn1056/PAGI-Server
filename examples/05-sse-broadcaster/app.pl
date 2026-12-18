use v5.40;
use Future::AsyncAwait;

# Without Future::IO, send the events back to back.
my $has_timer = eval { require Future::IO; 1 };

async sub app ($scope, $receive, $send) {
    die "Unsupported scope type: $scope->{type}" if $scope->{type} ne 'sse';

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
        await Future::IO->sleep(1) if $has_timer;
        await $send->({ type => 'sse.send', %$msg });
    }

    # Only a complete stream gets a close event.
    await $send->({ type => 'sse.close' });
}

\&app;
