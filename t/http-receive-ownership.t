use strict;
use warnings;
use Test2::V0;
use Scalar::Util qw(weaken);
use PAGI::Server::Connection;
use PAGI::Server::Protocol::HTTP1;

# A named async receive must not retain its connection in either its lexical
# variables or @_. Exercise the public-to-the-app receive closure while keeping
# the Future alive, so a strong reference hidden in the suspended frame fails.
for my $body_complete (0, 1) {
    subtest 'pending receive does not own connection: ' .
        ($body_complete ? 'after body' : 'waiting for body') => sub {
        my $conn = PAGI::Server::Connection->new(
            protocol => PAGI::Server::Protocol::HTTP1->new);
        my $receive = $conn->_create_receive({ content_length => 4 });
        if ($body_complete) {
            $conn->{buffer} = 'body';
            is($receive->()->get, { type => 'http.request', body => 'body', more => 0 },
                'body consumed before waiting for disconnect');
        }
        my $future = $receive->();
        ok(!$future->is_ready, 'receive is suspended');
        weaken(my $weak_conn = $conn);
        undef $conn;
        ok(!defined $weak_conn, 'suspended receive does not keep connection alive');
        $future->cancel;
        ok($future->is_cancelled, 'suspended receive can be cancelled');
        is($receive->()->get, { type => 'http.disconnect' },
            'retained receive closure reports a released connection');
    };
}

subtest 'repeated receives preserve body position and wake for new data' => sub {
    my $conn = PAGI::Server::Connection->new;
    my $receive = $conn->_create_receive({ content_length => 65540 });
    $conn->{buffer} = 'x' x 65536;
    is($receive->()->get, { type => 'http.request', body => 'x' x 65536, more => 1 },
        'first chunk leaves more body');
    my $future = $receive->();
    ok(!$future->is_ready, 'next call waits for the remaining body');
    $conn->{buffer} = 'tail';
    $conn->_wake_receive_pending;
    is($future->get, { type => 'http.request', body => 'tail', more => 0 },
        'resumed call reads only remaining bytes');
    my $after = $receive->();
    ok(!$after->is_ready, 'completed body waits for disconnect on next call');
    $after->cancel;
};

subtest 'a retained receive belongs to the completed keep-alive request' => sub {
    my $conn = PAGI::Server::Connection->new;
    $conn->{current_connection_state} = PAGI::Server::ConnectionState->new(connection => $conn);
    my $receive = $conn->_create_receive({ content_length => 0 });
    $receive->()->get;
    $conn->_h1_end_scope_output;

    # The connection now carries a different request.
    $conn->{h1_seq} = 'initial';
    $conn->{current_connection_state} = PAGI::Server::ConnectionState->new(connection => $conn);
    my $message = { type => 'websocket.receive', text => 'hello' };
    push @{$conn->{receive_queue}}, $message;
    my $later = $receive->();
    ok($later->is_done, 'the old receive did not park on the new request');
    is($later->get, { type => 'http.disconnect' }, 'the old scope ended') if $later->is_done;
    is($conn->{receive_queue}, [$message], 'the next scope keeps its pending event');
    ok($conn->{current_connection_state}->is_connected, 'the next request is still live');
};

for my $kind (qw(http sse)) {
    subtest "$kind first read after abort ignores buffered input" => sub {
        my $conn = PAGI::Server::Connection->new(max_disconnect_receives => 1);
        my $state = $conn->{current_connection_state} = PAGI::Server::ConnectionState->new(connection => $conn);
        $conn->{buffer} = 'abc';
        my $request = { content_length => 3 };
        my $receive = $kind eq 'sse' ? $conn->_create_sse_receive($request)
                                     : $conn->_create_receive($request);
        $state->_mark_disconnected('app_abort');
        for (1 .. 3) {
            my $read = $receive->();
            ok($read->is_failed, 'a terminal scope cannot deliver buffered input');
            is([($read->failure)[1,2]], ['pagi.disconnected', 'app_abort'], 'failure survives the event cap')
                if $read->is_failed;
        }
        is($conn->{buffer}, 'abc', 'no bytes consumed');
        undef $conn;
        my $late = $receive->();
        ok($late->is_failed, 'failure survives transport release');
        is([($late->failure)[1,2]], ['pagi.disconnected', 'app_abort'], 'scope keeps its reason')
            if $late->is_failed;
    };
}

for my $body_complete (0, 1) {
    subtest "a dying callback cannot strand another receive (EOF=$body_complete)" => sub {
        my $conn = PAGI::Server::Connection->new;
        my $state = $conn->{current_connection_state} = PAGI::Server::ConnectionState->new(connection => $conn);
        my $read = $conn->_create_receive({content_length => 3, body_complete => $body_complete});
        my @waiting = map { $read->() } 1 .. 3;
        $waiting[0]->on_fail(sub { die "receive observer died\n" });
        $state->_mark_disconnected('client_closed');
        $conn->_wake_receive_pending;
        is [map { $_->state } @waiting], [qw(failed failed failed)];
    };
}

subtest 'retired reads release their place while a live reader can repark' => sub {
    my $conn = PAGI::Server::Connection->new;
    my $receive = $conn->_create_receive({ content_length => 4 });
    my $waiting = $receive->();
    $receive->()->cancel for 1 .. 100;
    is scalar @{$conn->{receive_pending}}, 1, 'only one live reader';
    $conn->_wake_receive_pending;
    ok !$waiting->is_ready, 'no input yet';
    $conn->{buffer} = 'data';
    $conn->_wake_receive_pending;
    is $waiting->get->{body}, 'data', 'next wake still reaches that reader';
};

done_testing;
