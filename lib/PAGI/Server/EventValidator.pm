package PAGI::Server::EventValidator;

use strict;
use warnings;

our $VERSION = '0.003000';

use Carp qw(croak);
use Scalar::Util ();
use Encode ();

# Explicit opt-in. A missing or incompatible requested build is a startup
# error, so an unavailable accelerator is visible to the operator.
use constant HEADER_XS => do {
    if (($ENV{PAGI_SERVER_XS} // '') eq '1') {
        require PAGI::Server::XS;
        PAGI::Server::XS->VERSION('0.002');
        1;
    } else { 0 }
};

# --- Primitive shape checks (anchored; undef and refs are always false) ---

sub _is_nonneg_int {
    my ($v) = @_;
    return defined $v && !ref $v && $v =~ /\A[0-9]+\z/;
}

sub _is_bool01 {
    my ($v) = @_;
    return defined $v && !ref $v && $v =~ /\A[01]\z/;
}

sub _is_nonneg_number {
    my ($v) = @_;
    return defined $v && !ref $v && $v =~ /\A[0-9]+(?:\.[0-9]+)?\z/;
}

# A response's status is final: three digits, 200 to 599. 1xx belongs to the
# server, and a leading zero, sign, fraction or padding would go to the wire
# as given.
sub _is_final_status {
    my ($v) = @_;
    return defined $v && !ref $v && $v =~ /\A[2-5][0-9]{2}\z/;
}

sub _check_status {
    my ($event_type, $status) = @_;
    return if _is_final_status($status);
    my $got = defined $status ? _escape_nonprintable("$status") : 'undef';
    die "$event_type 'status' must be 200 to 599 (got '$got')\n";
}

# Bytes are characters <= 0xFF, whatever Perl's internal UTF-8 flag says. A
# wider character cannot be written to a socket: it dies in syswrite, outside
# any application's send, and takes the server down with it.
sub _is_bytes {
    my $copy = $_[0];
    return utf8::downgrade($copy, 1);
}

# --- Shared header validation (PAGI Www.pod "Header byte safety") ---
# A name is an RFC 9110 token (S5.1). A value is an RFC 9110 field value
# (S5.5): empty, or bytes 0x21-0x7E and 0x80-0xFF with SP and HTAB allowed
# only between two of them. A message shows the offending character by code
# and offset; it may show the name, escaped, and never shows the value.

my %CHAR_NAME = ("\t" => 'HTAB', ' ' => 'SP', "\r" => 'CR', "\n" => 'LF',
    "\0" => 'NUL', "\x7F" => 'DEL');

sub _describe_char {
    my ($c) = @_;
    my $ord = ord $c;
    return "a character above 0xFF (" . sprintf('\x{%x}', $ord) . ")" if $ord > 0xFF;
    my $code = sprintf '\x%02x', $ord;
    return "$CHAR_NAME{$c} ($code)"            if exists $CHAR_NAME{$c};
    return "a control character ($code)"      if $ord < 0x20;
    return "a non-ASCII byte ($code)"         if $ord >= 0x80;
    return "'$c' ($code)";
}

sub _escape_nonprintable {
    my ($text) = @_;
    $text =~ s/([^\x20-\x7E])/ord $1 > 0xFF ? sprintf('\x{%x}', ord $1) : sprintf('\x%02x', ord $1)/ge;
    return $text;
}

# Each returns undef for a valid name or value, else the problem, beginning
# "name" or "value".
sub _header_name_problem {
    my ($name) = @_;
    return 'name is empty' if $name eq '';
    return undef unless $name =~ /[^!#\$%&'*+\-.^_`|~0-9A-Za-z]/;
    my $at = $-[0];
    return "name '" . _escape_nonprintable($name) . "' contains " . _describe_char(substr $name, $at, 1)
        . " at offset $at (a header name must be an RFC 9110 token)";
}

sub _header_value_problem {
    my ($value) = @_;
    if ($value =~ /[^\t\x20-\x7E\x80-\xFF]/) {
        my $at = $-[0];
        my $c  = substr $value, $at, 1;
        return 'value contains ' . _describe_char($c) . " at offset $at"
            . (ord $c > 0xFF ? ' (encode it to bytes)' : '');
    }
    return 'value starts with ' . _describe_char($1) . '; trim it' if $value =~ /\A([ \t])/;
    return 'value ends with '   . _describe_char($1) . '; trim it' if $value =~ /([ \t])\z/;
    return undef;
}

# A response frames its body by content-length, so it may carry one field
# line holding one decimal number (RFC 9110 S8.6). A list ('5, 5') or a
# second line, equal or not, is a framing ambiguity and fails.
sub _check_content_length {
    my ($headers, $event_type) = @_;
    my $first;
    for my $i (0 .. $#$headers) {
        my ($name, $value) = @{ $headers->[$i] };
        next unless lc $name eq 'content-length';
        my $where = "$event_type header $i ('" . _escape_nonprintable($name) . "')";
        die "$where: content-length appears more than once (also header $first)\n"
            if defined $first;
        die "$where: content-length must be one decimal number\n"
            unless $value =~ /\A[0-9]+\z/;
        $first = $i;
    }
    return;
}

sub count_body_bytes {
    my ($count, $bytes, $terminal) = @_;
    my ($declared, $remaining) = @$count{qw(declared remaining)};
    die "http.response.body would send $bytes bytes, " . ($bytes - $remaining)
        . " more than the declared content-length ($declared)\n"
        if $bytes > $remaining;
    my $left = $remaining - $bytes;
    die "http.response.body ends the response $left bytes short of the declared content-length ($declared)\n"
        if $terminal && $left > 0;
    return +{ declared => $declared, remaining => $left };
}

sub declared_content_length {
    my ($headers) = @_;
    for my $h (@$headers) {
        return 0 + $h->[1] if lc $h->[0] eq 'content-length';
    }
    return undef;
}

sub check_header_value {
    my ($value) = @_;
    my $problem = _header_value_problem($value);
    die "Invalid header $problem\n" if defined $problem;
    return $value;
}

sub check_header_name {
    my ($name) = @_;
    my $problem = _header_name_problem($name);
    die "Invalid header $problem\n" if defined $problem;
    return $name;
}

sub validate_headers {
    my ($headers, $event_type) = @_;
    die "$event_type 'headers' must be an array reference\n"
        unless ref $headers eq 'ARRAY';
    for my $i (0 .. $#$headers) {
        my $h = $headers->[$i];
        die "$event_type headers: each header must be a 2-element array reference\n"
            unless ref $h eq 'ARRAY' && @$h == 2;
        die "$event_type headers: header name and value must be defined strings\n"
            if !defined $h->[0] || !defined $h->[1] || ref $h->[0] || ref $h->[1];
        if (defined(my $problem = _header_name_problem($h->[0]))) {
            die "$event_type header $i: $problem\n";
        }
        if (defined(my $problem = _header_value_problem($h->[1]))) {
            die "$event_type header $i ('" . _escape_nonprintable($h->[0]) . "'): $problem\n";
        }
    }
    return;
}

# =============================================================================
# PAGI::Server::EventValidator - Mandatory outgoing-event validation
#
# Per main.mkdn: Servers must raise exceptions if events are missing required
# fields, event fields are of the wrong type, the type is unrecognized, or
# events arrive out of sequence.
#
# This module is the shared authority for both event shape and send-sequence
# validation. Every send path in PAGI::Server::Connection and the lifespan
# send path in PAGI::Server call it unconditionally, in every environment;
# there is no way to disable it.
# =============================================================================

# =============================================================================
# HTTP Event Validation
# =============================================================================

sub validate_http_send {
    my ($event, $opts) = @_;
    my $ext = ($opts && $opts->{extensions}) || {};
    my $type = $event->{type} // '';

    if ($type eq 'http.response.start') {
        _validate_http_response_start($event);
    }
    elsif ($type eq 'http.response.body') {
        _validate_http_response_body($event);
    }
    elsif ($type eq 'http.response.trailers') {
        _validate_http_response_trailers($event);
    }
    elsif ($type eq 'http.fullflush') {
        die "Extension not enabled: fullflush\n"
            unless exists $ext->{fullflush};
    }
    else {
        die "Unrecognized event type '$type' for http protocol\n";
    }
    return;
}

sub _validate_http_response_start {
    my ($event) = @_;

    # status is required, 200 to 599
    die "http.response.start requires 'status' field\n"
        unless exists $event->{status};
    _check_status('http.response.start', $event->{status});

    # headers must be a valid tuple list if present, with at most one
    # decimal content-length
    if (exists $event->{headers} && defined $event->{headers}) {
        # XS only certifies valid ordinary tuples. Perl owns diagnostics
        # and their priority, including shape errors before framing errors.
        my $headers = $event->{headers};
        unless (HEADER_XS && PAGI::Server::XS::_valid_start($headers)) {
            validate_headers($headers, 'http.response.start');
            _check_content_length($event->{headers}, 'http.response.start');
        }
    }

    # trailers must be 0 or 1 if present
    if (exists $event->{trailers} && defined $event->{trailers}) {
        die "http.response.start 'trailers' must be 0 or 1\n"
            unless _is_bool01($event->{trailers});
    }
}

sub _validate_http_response_body {
    my ($event) = @_;

    # Exactly one of body, file, or fh must be present
    my $has_body = exists $event->{body};
    my $has_file = exists $event->{file};
    my $has_fh = exists $event->{fh};
    my $count = $has_body + $has_file + $has_fh;

    die "http.response.body requires exactly one of body/file/fh (got $count)\n"
        unless $count <= 1;  # 0 is OK - defaults to empty body

    # A body is bytes (PAGI Www.pod): a plain reference would go out as its
    # address, ARRAY(0x...).
    die "http.response.body 'body' must be bytes, not a " . ref($event->{body}) . " reference\n"
        if $has_body && ref $event->{body} && !Scalar::Util::blessed($event->{body});

    die "http.response.body 'body' contains a character above 0xFF (encode it to bytes)\n"
        if $has_body && defined $event->{body} && !ref $event->{body}
            && !_is_bytes($event->{body});

    # offset must be a non-negative integer if present
    if (exists $event->{offset} && defined $event->{offset}) {
        die "http.response.body 'offset' must be a non-negative integer\n"
            unless _is_nonneg_int($event->{offset});
    }

    # length must be a non-negative integer if present
    if (exists $event->{length} && defined $event->{length}) {
        die "http.response.body 'length' must be a non-negative integer\n"
            unless _is_nonneg_int($event->{length});
    }

    # more must be 0 or 1 if present
    if (exists $event->{more} && defined $event->{more}) {
        die "http.response.body 'more' must be 0 or 1\n"
            unless _is_bool01($event->{more});
    }
}

sub _validate_http_response_trailers {
    my ($event) = @_;

    # headers must be a valid tuple list if present
    validate_headers($event->{headers}, 'http.response.trailers')
        if exists $event->{headers} && defined $event->{headers};
}

# =============================================================================
# WebSocket Event Validation
# =============================================================================

sub validate_websocket_send {
    my ($event, $opts) = @_;
    my $type = $event->{type} // '';

    if ($type eq 'websocket.accept') {
        _validate_websocket_accept($event);
    }
    elsif ($type eq 'websocket.send') {
        _validate_websocket_send_event($event);
    }
    elsif ($type eq 'websocket.close') {
        _validate_websocket_close($event);
    }
    elsif ($type eq 'websocket.keepalive') {
        _validate_websocket_keepalive($event);
    }
    elsif ($type eq 'http.response.start' || $type eq 'http.response.body'
        || $type eq 'http.response.trailers') {
        # Refusing the handshake is an ordinary HTTP response on this scope,
        # "with exactly the semantics those events have on an http scope"
        # (Www.pod "Refusing the handshake"), so the rules are the http ones
        # rather than a parallel set.
        validate_http_send($event, $opts);
        # Www.pod "Refusing the handshake": 101 is the HTTP/1.1 acceptance and
        # any HTTP/2 2xx answer to the CONNECT opens the tunnel (RFC 8441
        # section 5), so a refusal's status is 300 or above.
        if ($type eq 'http.response.start' && defined $event->{status}
            && _is_nonneg_int($event->{status}) && $event->{status} < 300) {
            die "WebSocket refusal status must be 300 or above (got $event->{status})\n";
        }
    }
    else {
        die "Unrecognized event type '$type' for websocket protocol\n";
    }
    return;
}

sub _validate_websocket_accept {
    my ($event) = @_;

    # headers must be a valid tuple list if present
    validate_headers($event->{headers}, 'websocket.accept')
        if exists $event->{headers} && defined $event->{headers};
}

sub _validate_websocket_send_event {
    my ($event) = @_;

    # Exactly one of bytes or text must be present and defined
    my $count = (defined $event->{bytes} ? 1 : 0) + (defined $event->{text} ? 1 : 0);

    die "websocket.send requires exactly one of bytes/text (got $count)\n"
        unless $count == 1;

    die "websocket.send 'bytes' must be bytes, not a " . ref($event->{bytes}) . " reference\n"
        if ref $event->{bytes} && !Scalar::Util::blessed($event->{bytes});

    die "websocket.send 'bytes' contains a character above 0xFF (encode it to bytes, or send text)\n"
        if defined $event->{bytes} && !ref $event->{bytes} && !_is_bytes($event->{bytes});
}

sub _validate_websocket_close {
    my ($event) = @_;

    # code must be a non-negative integer if present
    if (exists $event->{code} && defined $event->{code}) {
        die "websocket.close 'code' must be a non-negative integer\n"
            unless _is_nonneg_int($event->{code});
    }

    # RFC 6455 5.5: a close frame's payload is at most 125 bytes, the 2-byte
    # code and the reason, which is sent as UTF-8.
    if (exists $event->{reason} && defined $event->{reason}) {
        die "websocket.close 'reason' must be a string\n"
            if ref $event->{reason};
        my $bytes = $event->{reason};
        utf8::encode($bytes);
        die "websocket.close 'reason' must be at most 123 bytes as UTF-8 (got "
            . length($bytes) . ")\n"
            if length($bytes) > 123;
    }
}

sub _validate_websocket_keepalive {
    my ($event) = @_;

    # interval is required (Number)
    die "websocket.keepalive requires 'interval' field\n"
        unless exists $event->{interval};
    die "websocket.keepalive 'interval' must be a non-negative number\n"
        unless _is_nonneg_number($event->{interval});

    # timeout must be a non-negative number if present
    if (exists $event->{timeout} && defined $event->{timeout}) {
        die "websocket.keepalive 'timeout' must be a non-negative number\n"
            unless _is_nonneg_number($event->{timeout});
    }
}

# =============================================================================
# SSE Event Validation
# =============================================================================

sub validate_sse_send {
    my ($event, $opts) = @_;
    my $ext = ($opts && $opts->{extensions}) || {};
    my $type = $event->{type} // '';

    if ($type eq 'sse.start') {
        _validate_sse_start($event);
    }
    elsif ($type eq 'sse.send') {
        _validate_sse_send_event($event);
    }
    elsif ($type eq 'sse.comment') {
        _validate_sse_comment($event);
    }
    elsif ($type eq 'sse.keepalive') {
        _validate_sse_keepalive($event);
    }
    elsif ($type eq 'sse.close') {
        _validate_sse_close($event);
    }
    elsif ($type eq 'http.response.start' || $type eq 'http.response.body'
        || $type eq 'http.response.trailers') {
        # Refusing the stream is an ordinary HTTP response on this scope,
        # "with exactly the semantics those events have on an http scope"
        # (Www.pod "Refusing the stream"). Unlike a WebSocket refusal it may
        # carry any status, 200 included: the scope is distinguished from a
        # stream by the event that answers it, not by the status.
        validate_http_send($event, $opts);
    }
    elsif ($type eq 'http.fullflush') {
        die "Extension not enabled: fullflush\n"
            unless exists $ext->{fullflush};
    }
    else {
        die "Unrecognized event type '$type' for sse protocol\n";
    }
    return;
}

sub _validate_sse_close {
    my ($event) = @_;

    # reason is optional and server-side only; if present it must be a string
    if (exists $event->{reason} && defined $event->{reason}) {
        die "sse.close 'reason' must be a string\n"
            if ref $event->{reason};
    }
}

sub _validate_sse_start {
    my ($event) = @_;

    # status, if present, is 200 to 599
    _check_status('sse.start', $event->{status})
        if exists $event->{status} && defined $event->{status};

    # headers must be a valid tuple list if present
    validate_headers($event->{headers}, 'sse.start')
        if exists $event->{headers} && defined $event->{headers};
}

sub _validate_sse_send_event {
    my ($event) = @_;

    # data is required (String)
    die "sse.send requires 'data' field\n"
        unless exists $event->{data};
    die "sse.send 'data' must be a string\n"
        unless defined $event->{data} && !ref $event->{data};

    for my $f (qw(event id)) {
        next unless exists $event->{$f} && defined $event->{$f};
        die "sse.send '$f' must be a string\n" if ref $event->{$f};
        die "sse.send '$f' must not contain newline characters\n"
            if $event->{$f} =~ /[\r\n]/;
    }
    if (exists $event->{retry} && defined $event->{retry}) {
        die "sse.send 'retry' must be a non-negative integer\n"
            unless _is_nonneg_int($event->{retry});
    }
}

sub _validate_sse_comment {
    my ($event) = @_;

    # comment is required (String)
    die "sse.comment requires 'comment' field\n"
        unless exists $event->{comment};
    die "sse.comment 'comment' must be a string\n"
        unless defined $event->{comment} && !ref $event->{comment};
}

sub _validate_sse_keepalive {
    my ($event) = @_;

    # interval is required (Number)
    die "sse.keepalive requires 'interval' field\n"
        unless exists $event->{interval};
    die "sse.keepalive 'interval' must be a non-negative number\n"
        unless _is_nonneg_number($event->{interval});

    # comment is optional (String); when present it must be encodable as
    # UTF-8 -- validated here, at arm time, so an unencodable comment fails
    # THIS send's Future instead of dying later inside the keepalive timer
    # tick (which would escape uncaught and unwind the event loop).
    if (exists $event->{comment} && defined $event->{comment}) {
        # Copy into a lexical before encoding: Encode::encode consumes its
        # input string in place, and encoding the caller's own $event->{comment}
        # directly would leave it mutated (or emptied) out from under the
        # caller after this validation-only check.
        my $comment = $event->{comment};
        my $ok = !ref($comment)
            && eval { Encode::encode('UTF-8', $comment, Encode::FB_CROAK); 1 };
        die "sse.keepalive 'comment' must be a UTF-8-encodable string\n"
            unless $ok;
    }
}

# =============================================================================
# Lifespan Event Validation
# =============================================================================

sub validate_lifespan_send {
    my ($event) = @_;
    my $type = $event->{type} // '';

    if ($type eq 'lifespan.startup.complete' or $type eq 'lifespan.shutdown.complete') {
        # no fields beyond type
    }
    elsif ($type eq 'lifespan.startup.failed' or $type eq 'lifespan.shutdown.failed') {
        if (exists $event->{message} && defined $event->{message}) {
            die "$type 'message' must be a string\n" if ref $event->{message};
        }
    }
    else {
        die "Unrecognized event type '$type' for lifespan protocol\n";
    }
    return;
}

# =============================================================================
# Sequence State Machines
#
# Each advance_* function is a pure transition function: given the current
# per-connection sequence state and a (shape-already-validated) event, it
# returns the next state or croaks describing the send-order violation.
# Dispatchers run shape validation first and call these separately.
# =============================================================================

sub _http_body_is_opaque {
    my ($event) = @_;
    return defined $event->{file} || defined $event->{fh};
}

sub _http_body_is_terminal {
    my ($event) = @_;
    return 1 if _http_body_is_opaque($event);
    my $more = $event->{more} // 0;
    return !$more;
}

sub advance_http {
    my ($state, $event) = @_;
    my $type = $event->{type} // '';

    die "cannot send '$type': response already complete\n"
        if $state eq 'complete';

    if ($state eq 'initial') {
        die "cannot send '$type' before http.response.start\n"
            unless $type eq 'http.response.start';
        return $event->{trailers} ? 'started_t' : 'started';
    }

    die "cannot send duplicate http.response.start\n"
        if $type eq 'http.response.start';

    if ($type eq 'http.response.trailers') {
        die "cannot send http.response.trailers: trailers were not declared or body is not complete\n"
            unless $state eq 'awaiting_trailers';
        return 'complete';
    }

    return $state if $type eq 'http.fullflush';

    if ($type eq 'http.response.body') {
        # A response's body is either a sequence of inline events or a single
        # file/fh event, never both (PAGI::Spec::Www, "Payload kinds do not
        # mix within a response"). The '_i' suffix records that inline bytes
        # were delivered; once set, a delegated payload can no longer join
        # them. An intermediary that transforms body bytes commits to an
        # encoding before it could know a file event was coming, and cannot
        # apply it to bytes the server streams on the application's behalf.
        die "cannot send a file/fh body after inline body bytes\n"
            if _http_body_is_opaque($event) && $state =~ /_i\z/;

        if ($state =~ /\Astarted(_t)?(?:_i)?\z/) {
            my $trailers_declared = $1 ? '_t' : '';
            return _http_body_is_terminal($event)
                 ? ($trailers_declared ? 'awaiting_trailers' : 'complete')
                 : "started${trailers_declared}_i";
        }
    }

    # awaiting_trailers state only accepts trailers/fullflush (handled above);
    # anything else here means a body chunk arrived after completion was
    # already declared but before the required trailers were sent.
    die "cannot send '$type' during http response phase '$state'\n";
}

# The refusal branch of both machines below abbreviates advance_http: it
# answers 'refusal_complete' for any terminal-looking body or trailers event,
# because it cannot see whether the start declared trailers, and because a
# send the http machine goes on to reject must leave no state behind. A caller
# that also runs advance_http for the refusal (the server's send closures do,
# through the delegated HTTP send path) takes that machine's answer as the
# fact: 'refusal_complete' exactly when the response it is has completed.
sub advance_websocket {
    my ($state, $event) = @_;
    my $type = $event->{type} // '';

    die "cannot send '$type' after websocket.close\n"
        if $state eq 'closed';
    die "cannot send '$type': refusal already complete\n"
        if $state eq 'refusal_complete';

    if ($state eq 'connecting') {
        return 'accepted' if $type eq 'websocket.accept';
        # Www.pod "Refusing the handshake": websocket.accept and the refusal's
        # http.response.start are the only handshake choices and are mutually
        # exclusive. websocket.close is not one of them -- sent before accept
        # it is out of sequence ("Close - send event").
        return 'refusing' if $type eq 'http.response.start';
        die "cannot send '$type' before websocket.accept\n";
    }

    if ($state eq 'accepted') {
        return 'accepted' if $type eq 'websocket.send' || $type eq 'websocket.keepalive';
        return 'closed' if $type eq 'websocket.close';
        die "cannot send '$type' after websocket.accept\n";
    }

    if ($state eq 'refusing') {
        return _http_body_is_terminal($event) ? 'refusal_complete' : 'refusing'
            if $type eq 'http.response.body';
        return 'refusal_complete' if $type eq 'http.response.trailers';
        die "cannot send '$type' after http.response.start\n";
    }

    die "cannot send '$type' in websocket state '$state'\n";
}

sub advance_sse {
    my ($state, $event) = @_;
    my $type = $event->{type} // '';

    if ($state eq 'closed') {
        return 'closed' if $type eq 'sse.close';
        die "cannot send '$type' after sse.close\n";
    }
    die "cannot send '$type': refusal already complete\n"
        if $state eq 'refusal_complete';

    if ($state eq 'initial') {
        return 'streaming' if $type eq 'sse.start';
        return 'refusing' if $type eq 'http.response.start';
        die "cannot send '$type' before sse.start\n";
    }

    if ($state eq 'streaming') {
        return 'streaming' if $type eq 'sse.send' || $type eq 'sse.comment' || $type eq 'sse.keepalive' || $type eq 'http.fullflush';
        return 'closed' if $type eq 'sse.close';
        die "cannot send duplicate sse.start\n"
            if $type eq 'sse.start';
        die "cannot send '$type' after sse.start\n";
    }

    if ($state eq 'refusing') {
        return _http_body_is_terminal($event) ? 'refusal_complete' : 'refusing'
            if $type eq 'http.response.body';
        return 'refusal_complete' if $type eq 'http.response.trailers';
        die "cannot send '$type' after http.response.start\n";
    }

    die "cannot send '$type' in sse state '$state'\n";
}

# The lifecycle questions every scope kind answers the same way, phrased
# once over the states the advance_* functions return.
my %STARTED = (
    http      => { started => 1, started_t => 1, started_i => 1, started_t_i => 1,
                   awaiting_trailers => 1, complete => 1 },
    websocket => { accepted => 1, refusing => 1, refusal_complete => 1, closed => 1 },
    sse       => { streaming => 1, refusing => 1, refusal_complete => 1, closed => 1 },
);
my %SEND_CLEAN = (
    http      => { complete => 1 },
    websocket => { refusal_complete => 1, closed => 1 },
    sse       => { refusal_complete => 1, closed => 1 },
);

sub scope_started {
    my ($kind, $state) = @_;
    my $t = $STARTED{$kind} or croak "unknown scope kind '$kind'";
    return $t->{$state // ''} ? 1 : 0;
}

sub scope_send_clean {
    my ($kind, $state) = @_;
    my $t = $SEND_CLEAN{$kind} or croak "unknown scope kind '$kind'";
    return $t->{$state // ''} ? 1 : 0;
}

sub advance_lifespan {
    my ($state, $event) = @_;
    my $type = $event->{type} // '';

    if ($state eq 'startup_pending') {
        return 'running' if $type eq 'lifespan.startup.complete';
        return 'finished' if $type eq 'lifespan.startup.failed';
    }
    elsif ($state eq 'shutdown_pending') {
        return 'finished' if $type eq 'lifespan.shutdown.complete' || $type eq 'lifespan.shutdown.failed';
    }

    die "cannot send '$type' during lifespan phase '$state'\n";
}

1;

__END__

=head1 NAME

PAGI::Server::EventValidator - Mandatory outgoing-event validation

=head1 SYNOPSIS

    use PAGI::Server::EventValidator;

    # Shape validation (per protocol family)
    PAGI::Server::EventValidator::validate_http_send($event, \%opts);

    # Send-sequence validation (pure state-transition functions)
    my $next_state = PAGI::Server::EventValidator::advance_http($state, $event);

=head1 DESCRIPTION

This module is the shared, mandatory validator for every event a PAGI
application sends to the server. C<PAGI::Server::Connection> calls it on
every send path (HTTP/1, HTTP/2, WebSocket, SSE) and C<PAGI::Server> calls
it on the lifespan send path; validation cannot be disabled and runs in
every environment, including production. It checks that:

=over 4

=item * Required fields are present

=item * Field types are correct

=item * Mutually exclusive fields are handled properly

=item * The event type is recognized (and, for extension-gated types, the
extension is enabled)

=item * Events arrive in a legal order for their protocol family (see the
C<advance_*> functions)

=back

A malformed, mis-sequenced, unrecognized, or unadvertised-extension event
causes the corresponding C<$send> Future to fail; see
L<PAGI::Server::Connection> for how these functions are wired into each
send path.

Each of these failures dies with a message that ends in a newline, so Perl
adds no file and line: the message names the problem in the application's
send rather than a line inside the server. The one exception is a caller
bug: C<scope_started> and C<scope_send_clean> croak on an unknown scope
kind.

=head1 FUNCTIONS

=head2 validate_http_send($event, $opts)

Validates HTTP send events: C<http.response.start>, C<http.response.body>,
C<http.response.trailers>, C<http.fullflush>. An C<http.response.start>
C<status> must be three digits from C<200> to C<599> (C<204> and C<'204'>
pass; C<'0204'>, C<101>, C<600> and C<200.0> fail with
C<"http.response.start 'status' must be 200 to 599 (got '0204')">), because
the server writes the status to the wire as given and C<1xx> responses are
the server's own. An C<http.response.body>
C<body> must be bytes: a character above 0xFF dies (before this check one
reached the socket write and killed the server). C<$opts> is an optional hash
reference of the form C<< { extensions => \%scope_extensions } >>;
C<http.fullflush> dies with C<"Extension not enabled: fullflush"> unless
C<$opts-E<gt>{extensions}{fullflush}> exists. Any other event type dies
with C<"Unrecognized event type '$type' for http protocol">.

=head2 validate_websocket_send($event, $opts)

Validates WebSocket send events: C<websocket.accept>, C<websocket.send>
(whose C<bytes> must be bytes: a character above 0xFF dies; C<text> is
characters, encoded by the server),
C<websocket.close> (whose C<reason> must be a string of at most 123 bytes
as UTF-8, what RFC 6455 leaves for it in a close frame), C<websocket.keepalive>,
and the three HTTP response
events C<http.response.start>, C<http.response.body> and
C<http.response.trailers> that refuse the handshake. The refusal events are
delegated to C<validate_http_send>, so their rules are the C<http> scope's
own; nothing gates them, because refusing a handshake is not an extension
(PAGI::Spec::Www, "Refusing the handshake"). One rule is added on top: an
C<http.response.start> whose C<status> is below C<300> dies with
C<"WebSocket refusal status must be 300 or above (got $status)"> -- C<101>
is the HTTP/1.1 acceptance and any HTTP/2 C<2xx> answer to the C<CONNECT>
opens the tunnel, so neither is a refusal. C<$opts> is an optional hash
reference of the form C<< { extensions => \%scope_extensions } >>, passed
through to C<validate_http_send>. Any other event type dies with
C<"Unrecognized event type '$type' for websocket protocol">.

=head2 validate_sse_send($event, $opts)

Validates SSE send events: C<sse.start>, C<sse.send>, C<sse.comment>,
C<sse.keepalive>, C<sse.close>, C<http.fullflush>, and the three HTTP
response events C<http.response.start>, C<http.response.body> and
C<http.response.trailers> that refuse the stream. As on a C<websocket>
scope the refusal events are delegated to C<validate_http_send> and nothing
gates them, but no refusal status rule is added: an SSE refusal may carry any
status C<validate_http_send> accepts, C<200> included (PAGI::Spec::Www,
"Refusing the stream"). An C<sse.start> C<status>, when present, follows the
same C<200> to C<599> rule as C<http.response.start>. C<$opts> is an
optional hash reference of the form
C<< { extensions => \%scope_extensions } >>; C<http.fullflush> dies with
C<"Extension not enabled: fullflush"> unless
C<$opts-E<gt>{extensions}{fullflush}> exists. Any other event type dies
with C<"Unrecognized event type '$type' for sse protocol">.

C<sse.keepalive>'s C<comment> field is optional (defaults to C<''>), but
when present it is validated here, at arm time: it must be a defined
non-reference string that round-trips
C<Encode::encode('UTF-8', $comment, Encode::FB_CROAK)>, or this call dies
with C<"sse.keepalive 'comment' must be a UTF-8-encodable string">. This
keeps an unencodable comment from surfacing later as an uncaught die inside
the keepalive timer tick.

=head2 validate_lifespan_send($event)

Validates lifespan send events: C<lifespan.startup.complete>,
C<lifespan.startup.failed>, C<lifespan.shutdown.complete>,
C<lifespan.shutdown.failed>. For the C<*.failed> types, C<message> is
optional but must be a defined non-reference string when present. Any
other event type dies with
C<"Unrecognized event type '$type' for lifespan protocol">.

=head2 advance_http($state, $event)

Pure send-sequence transition function for the HTTP family. Does not
validate event shape; call C<validate_http_send> separately first. States:
C<initial>, C<started>, C<started_t> (trailers declared), C<awaiting_trailers>,
C<complete>. Starting state is C<initial>.

From C<initial>, C<http.response.start> advances to C<started>, or to
C<started_t> if the start event's C<trailers> field is true. From C<started>
or C<started_t>, C<http.response.body> events with a true C<more> field (and
no C<file>/C<fh>) keep the same state; a terminal body chunk (C<more> false,
absent, or a C<file>/C<fh> body) advances C<started> to C<complete> and
C<started_t> to C<awaiting_trailers>. C<http.response.trailers> only
succeeds from C<awaiting_trailers>, advancing to C<complete>.
C<http.fullflush> is legal in C<started>, C<started_t>, and
C<awaiting_trailers> and leaves the state unchanged.

Dies: any event in C<initial> other than C<http.response.start>
(C<"cannot send '<type>' before http.response.start">); C<http.response.start>
outside C<initial> (C<"cannot send duplicate http.response.start">);
C<http.response.trailers> outside C<awaiting_trailers>
(C<"cannot send http.response.trailers: trailers were not declared or body is not complete">);
any event once C<complete> (C<"cannot send '<type>': response already complete">).

=head2 advance_websocket($state, $event)

Pure send-sequence transition function for the WebSocket family. Does not
validate event shape; call C<validate_websocket_send> separately first.
States: C<connecting>, C<accepted>, C<refusing>, C<refusal_complete>,
C<closed>. Starting state is C<connecting>.

From C<connecting>: C<websocket.accept> advances to C<accepted>;
C<http.response.start> (refusing the handshake) advances to C<refusing>.
Those are the only two handshake choices and they are mutually exclusive.
From C<accepted>: C<websocket.send> and C<websocket.keepalive> keep
C<accepted>; C<websocket.close> advances to C<closed>. From C<refusing>:
C<http.response.body> with a true C<more> field keeps C<refusing>; a
terminal body chunk (C<more> false or absent, or a C<file>/C<fh> body) and
C<http.response.trailers> advance to C<refusal_complete>.

C<refusal_complete> here abbreviates C<advance_http>: this machine cannot
see whether the start declared trailers, and a refusal send the http
machine goes on to reject must leave no state behind. A caller that runs
C<advance_http> for the refusal as well -- the server's send closures do,
through the delegated HTTP send path -- takes that machine's answer as the
fact, and reports C<refusal_complete> exactly when the response it is has
reached C<complete>.

Dies: C<websocket.send>/C<websocket.keepalive>, and C<websocket.close>,
before accept (C<"cannot send '<type>' before websocket.accept"> -- a
pre-accept close is out of sequence, refusing is done with an HTTP
response); any refusal or accept event once C<accepted>
(C<"cannot send '<type>' after websocket.accept">); any non-body,
non-trailers event once a refusal has started
(C<"cannot send '<type>' after http.response.start">); any event once
C<closed> (C<"cannot send '<type>' after websocket.close">, including a
second C<websocket.close> - unlike SSE, WebSocket close is not idempotent);
any event once C<refusal_complete>
(C<"cannot send '<type>': refusal already complete">).

=head2 advance_sse($state, $event)

Pure send-sequence transition function for the SSE family. Does not
validate event shape; call C<validate_sse_send> separately first. States:
C<initial>, C<streaming>, C<refusing>, C<refusal_complete>, C<closed>.
Starting state is C<initial>.

From C<initial>: C<sse.start> advances to C<streaming>;
C<http.response.start> (refusing the stream) advances to C<refusing>. From
C<streaming>: C<sse.send>, C<sse.comment>, C<sse.keepalive>, and
C<http.fullflush> keep C<streaming>; C<sse.close> advances to C<closed>.
From C<refusing>: C<http.response.body> with a true C<more> field keeps
C<refusing>; a terminal body chunk and C<http.response.trailers> advance to
C<refusal_complete>, with the same abbreviation
C<advance_websocket> documents. From C<closed>, C<sse.close> is idempotent
and stays C<closed>.

Dies: any event in C<initial> other than C<sse.start>/a refusal start
(C<"cannot send '<type>' before sse.start">); a refusal start, or any other
event, once C<streaming> (C<"cannot send '<type>' after sse.start">); a
duplicate C<sse.start> (C<"cannot send duplicate sse.start">); any
non-body, non-trailers event once a refusal has started
(C<"cannot send '<type>' after http.response.start">); any event other
than C<sse.close> once C<closed> (C<"cannot send '<type>' after sse.close">);
any event once C<refusal_complete>
(C<"cannot send '<type>': refusal already complete">).

=head2 scope_started($kind, $state)

True once the application has sent the scope's start event, or the start of
its refusal: the moment the scope's response has begun. C<$kind> is
C<http>, C<websocket> or C<sse>; C<$state> is the state that scope's
C<advance_*> function last returned. Returns 1 or 0; an undefined C<$state>
is false. Croaks with C<"unknown scope kind '<kind>'"> for any other kind.

Started states are, for C<http>, everything past C<initial>; for
C<websocket>, C<accepted>, C<refusing>, C<refusal_complete> and C<closed>;
for C<sse>, C<streaming>, C<refusing>, C<refusal_complete> and C<closed>.

=head2 scope_send_clean($kind, $state)

True once the application's send side has reached a clean terminal state:
the terminal http body or trailers (C<complete>), a completed refusal
(C<refusal_complete>), C<websocket.close> or
C<sse.close> (C<closed>). C<$kind> and C<$state> are as for
C<scope_started>, and the same croak applies.

A websocket scope is also cleanly ended when the B<peer> sent the Close
frame, which is a receive-side fact this module never sees; callers OR that
in themselves.

=head2 advance_lifespan($state, $event)

Pure send-sequence transition function for the lifespan family. Does not
validate event shape; call C<validate_lifespan_send> separately first.
States: C<startup_pending>, C<running>, C<shutdown_pending>, C<finished>.
Starting state is C<startup_pending>. The server itself moves C<running> to
C<shutdown_pending> when it emits the shutdown event; this function does not
perform that transition.

From C<startup_pending>: C<lifespan.startup.complete> advances to
C<running>; C<lifespan.startup.failed> advances to C<finished>. From
C<shutdown_pending>: C<lifespan.shutdown.complete> or
C<lifespan.shutdown.failed> advances to C<finished>. Every other
C<($state, $event)> combination dies with
C<"cannot send '<type>' during lifespan phase '<state>'">.

=head2 check_header_value($value)

Checks a single header value against RFC 9110 S5.5: the value is empty, or
bytes C<0x21>-C<0x7E> and C<0x80>-C<0xFF> with SP and HTAB allowed only
between two of them. A character above 0xFF fails (a value is bytes; Perl's
internal UTF-8 flag does not matter). On failure dies with a
C<\n>-terminated message beginning C<Invalid header value> that names the
offending character by code and offset and does not include the value.
Returns C<$value> unchanged on success.

=head2 check_header_name($name)

Checks a single header name against RFC 9110 S5.1: the name is a non-empty
token, C<!#$%&'*+-.^_`|~>, digits and letters. Upper case is allowed. On
failure dies with a C<\n>-terminated message beginning C<Invalid header name>
that shows the name with its non-printable characters escaped and names the
offending character by code and offset. Returns C<$name> unchanged on
success.

=head2 validate_headers($headers, $event_type)

Validates a C<headers> field shared by every event shape that carries one
(C<http.response.start>, C<http.response.trailers>, C<websocket.accept>,
C<sse.start>).
C<$event_type> is the event type string used in its messages. Dies
unless C<$headers> is an array reference of 2-element array references,
each holding a defined, non-reference name and value. Each name and value
is then checked by the rules of C<check_header_name> and
C<check_header_value>; a failure dies with a C<\n>-terminated message that
names the event and the header's index (from 0), and for a value problem the
escaped name, for example
C<http.response.start header 2 ('x-v'): value contains CR (\x0d) at offset 1>.
Returns nothing.

An C<http.response.start> (on any scope, refusals included, but not
C<sse.start>) also fails unless it carries at most one C<content-length>
field line, compared case-insensitively, whose value is one decimal number
(RFC 9110 S8.6): C<'abc'>, C<'-1'>, C<'+5'>, an empty value and a list
such as C<'5, 5'> fail with
C<http.response.start header 1 ('content-length'): content-length must be one decimal number>,
and a second line, equal or not, with
C<... content-length appears more than once (also header 0)>.

=head2 declared_content_length($headers)

Returns the body length that C<$headers> declares, as a number, or undef
when no C<content-length> field line is present. The name is compared
case-insensitively. Call it only on headers that have passed
C<validate_http_send>, which guarantees there is at most one such line and
that it holds a decimal number.

=head2 count_body_bytes($count, $bytes, $terminal)

Counts one body send against a declared length. C<$count> is
C<< { declared => $n, remaining => $m } >>; C<$bytes> is the number of body
bytes the send would write, and C<$terminal> is true when the send ends the
body. Returns a new record with C<remaining> reduced by C<$bytes>, leaving
C<$count> unchanged. Dies with a C<\n>-terminated message, and changes
nothing, when the send would go past the declared length
(C<http.response.body would send 5 bytes, 2 more than the declared content-length (3)>)
or when a terminal send leaves bytes owing
(C<http.response.body ends the response 5 bytes short of the declared content-length (10)>).
PAGI::Server counts HTTP/1.x responses with it; HTTP/2 frames the body
itself and is not counted.

=head1 SEE ALSO

L<PAGI::Server>, L<PAGI::Server::Connection>

=cut
