package PAGITest::WebSocketMessages;

use v5.24;
use warnings;
use Future::AsyncAwait;
use Test2::V0 qw(ok);

# Field, value, UTF-8 flag, expected frame (FIN/opcode, length and payload).
# Compare against literal bytes so the framer can't mask its own mistakes.
my @messages = (
    [text  => "\xE9",        0, '8102c3a9'],
    [text  => "\xE9",        1, '8102c3a9'],
    [text  => "\xC3\xA9",    0, '8104c383c2a9'],
    [text  => "\x{1F642}",   1, '8104f09f9982'],
    [text  => "\x{D7FF}",    1, '8103ed9fbf'],
    [text  => "\x{E000}",    1, '8103ee8080'],
    [text  => "\x{FFFF}",    1, '8103efbfbf'],
    [text  => "\x{10FFFF}",  1, '8104f48fbfbf'],
    [bytes => "\0\x80\xFF",  0, '82030080ff'],
    [bytes => "\0\x80\xFF",  1, '82030080ff'],
    [bytes => "\xC3\xA9",    1, '8202c3a9'],
    [text  => '',            0, '8100'],
    [bytes => '',            0, '8200'],
    [text  => '0',           0, '810130'],
    [bytes => '0',           0, '820130'],
    [text  => 'a' x 125,     0, '817d' . ('61' x 125)],
    [text  => "\xE9" x 63,   0, '817e007e' . ('c3a9' x 63)],
    [bytes => "\xFF" x 126,  1, '827e007e' . ('ff' x 126)],
);

sub expected_wire {
    my $frames = join '', map { $_->[3] } @messages;
    return pack 'H*', $frames . '81026f6b880403e8c3a9';  # ok, Close 1000 with U+00E9
}

async sub send_messages {
    my ($send) = @_;
    my @invalid = (
        [text => chr(0xD800), 1],
        [text => chr(0xDFFF), 1],
        [text => chr(0x110000), 1],
        [bytes => chr(0x100), 1],
    );
    for my $case (@messages, @invalid) {
        my ($field, $value, $flag, $expected) = @$case;
        $flag ? utf8::upgrade($value) : utf8::downgrade($value);
        my $event = { type => 'websocket.send', $field => $value };
        my $work = $send->($event);
        if (defined $expected) {
            await $work;
        } else {
            eval { await $work };
            ok($work->is_failed, sprintf('%s U+%X fails the send Future', $field, ord $value));
        }
        ok($event->{$field} eq $value && !!utf8::is_utf8($event->{$field}) == $flag,
            "$field value and flag ($flag) unchanged");
    }
    await $send->({ type => 'websocket.send', text => 'ok' });
    await $send->({ type => 'websocket.close', code => 1000, reason => "\xE9" });
}

1;
