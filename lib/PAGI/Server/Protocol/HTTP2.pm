package PAGI::Server::Protocol::HTTP2;
use strict;
use warnings;

our $VERSION = '0.003000';

=encoding utf8

=head1 NAME

PAGI::Server::Protocol::HTTP2 - HTTP/2 protocol handler using nghttp2

=head1 SYNOPSIS

    use PAGI::Server::Protocol::HTTP2;

    my $proto = PAGI::Server::Protocol::HTTP2->new;

    if ($proto->available) {
        my $session = $proto->create_session(
            on_request => sub { ... },
            on_body    => sub { ... },
            on_close   => sub { ... },
        );
    }

=head1 DESCRIPTION

PAGI::Server::Protocol::HTTP2 provides HTTP/2 support for PAGI::Server
using the nghttp2 C library via Net::HTTP2::nghttp2.

Unlike HTTP/1.1, HTTP/2 uses binary framing, multiplexed streams on a
single connection, HPACK header compression, and per-stream flow control.

This module bridges nghttp2's callback-based API to PAGI's event model.

=cut

# HTTP/2 client connection preface (RFC 9113 Section 3.4)
use constant H2_CLIENT_PREFACE => "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
use constant H2_PREFACE_LENGTH => 24;

# Check for nghttp2 availability
our $AVAILABLE;
use constant MIN_NGHTTP2_VERSION => '0.014';
BEGIN {
    $AVAILABLE = eval {
        require Net::HTTP2::nghttp2;
        Net::HTTP2::nghttp2->VERSION(MIN_NGHTTP2_VERSION);
        require Net::HTTP2::nghttp2::Session;
        Net::HTTP2::nghttp2->available;
    } ? 1 : 0;
}

sub available { return $AVAILABLE }

=head2 available

    if (PAGI::Server::Protocol::HTTP2->available) { ... }

Returns true if HTTP/2 support is usable — that is, if Net::HTTP2::nghttp2
(at least version C<MIN_NGHTTP2_VERSION>) and its Session class loaded and the
underlying nghttp2 library reports itself available. Returns false otherwise.
Checked once at module load.

=head2 detect_preface

    if (PAGI::Server::Protocol::HTTP2->detect_preface($bytes)) { ... }

Returns true if C<$bytes> starts with the HTTP/2 client connection preface.
Used for h2c (cleartext HTTP/2) detection.

=cut

sub detect_preface {
    my ($class, $bytes) = @_;
    return 0 unless defined $bytes && length($bytes) >= H2_PREFACE_LENGTH;
    return substr($bytes, 0, H2_PREFACE_LENGTH) eq H2_CLIENT_PREFACE;
}

=head2 new

    my $proto = PAGI::Server::Protocol::HTTP2->new(
        max_concurrent_streams  => 100,                      # Default
        initial_window_size     => 65535,                    # Default
        max_frame_size          => 16384,                    # Default
        enable_push             => 0,                        # Default (disabled)
        enable_connect_protocol => 1,                        # Default (enabled, RFC 8441)
        max_header_list_size    => 65536,                    # Default (64KB)
        h2_rst_rate_limit       => { burst => 1000, rate => 33 }, # Default (Rapid Reset defense)
    );

Creates a new HTTP/2 protocol handler with the specified settings.

=cut

sub new {
    my ($class, %args) = @_;

    my $self = bless {
        max_concurrent_streams  => $args{max_concurrent_streams} // 100,
        initial_window_size     => $args{initial_window_size} // 65535,
        max_frame_size          => $args{max_frame_size} // 16384,
        enable_push             => $args{enable_push} // 0,
        enable_connect_protocol => $args{enable_connect_protocol} // 1,
        max_header_list_size    => $args{max_header_list_size} // 65536,
        h2_rst_rate_limit       => $args{h2_rst_rate_limit} // { burst => 1000, rate => 33 },
    }, $class;

    return $self;
}

=head2 create_session

    my $session = $proto->create_session(
        on_request => sub { ($stream_id, $pseudo, $headers, $has_body) = @_ },
        on_body    => sub { ($stream_id, $data, $eof) = @_ },
        on_close   => sub { ($stream_id, $error_code) = @_ },
        on_header_overflow => sub { ($stream_id) = @_ },
        on_frame_sent      => sub { ($stream_id, $type, $flags) = @_ },
    );

Creates a new HTTP/2 session for a connection. Returns a
L<PAGI::Server::Protocol::HTTP2::Session> wrapper.

C<on_header_overflow> is optional. It fires instead of C<on_request> when a
request's HEADERS block exceeds C<max_header_list_size> (RFC 9113 section
10.5.1): the caller is expected to submit a 431 response on the given
stream id (no request state was ever dispatched, so there is nothing to
clean up on the caller's side). If omitted, an oversized request is simply
never dispatched and no response is sent for it.

C<on_frame_sent> is optional. It fires with a frame's stream id, type and
flags once nghttp2 has serialized it -- the point at which an C<END_STREAM>
has claimed its place in the output. A handler may queue further frames, but
must not feed or extract the session from inside it.

C<on_invalid_frame>, C<on_nghttp2_error> and C<on_goaway> are optional, and
report what nghttp2 saw in the peer's frames. C<on_invalid_frame> fires with
the stream id, RFC 9113 frame type and C<NGHTTP2_ERR_*> code of a frame
nghttp2 rejected. C<on_nghttp2_error> fires with an C<NGHTTP2_ERR_*> code and
nghttp2's own diagnostic in words; nghttp2 offers one for a header field it
merely ignores as well as for one it rejects, and with the same code, so the
message is context and not a verdict. C<on_goaway> fires, with no arguments,
when the peer's C<GOAWAY> arrives -- the fact that separates a session nghttp2
ended on a violation from one the peer ended itself. All three are reports:
nghttp2 has already chosen the C<RST_STREAM> or C<GOAWAY> a violation calls
for.

=cut

sub create_session {
    my ($self, %callbacks) = @_;

    die "HTTP/2 not available (nghttp2 not installed)\n" unless $AVAILABLE;

    return PAGI::Server::Protocol::HTTP2::Session->new(
        protocol   => $self,
        on_request => $callbacks{on_request},
        on_body    => $callbacks{on_body},
        on_close   => $callbacks{on_close},
        on_header_overflow => $callbacks{on_header_overflow},
        on_frame_sent      => $callbacks{on_frame_sent},
        on_nghttp2_error   => $callbacks{on_nghttp2_error},
        on_invalid_frame   => $callbacks{on_invalid_frame},
        on_goaway          => $callbacks{on_goaway},
        settings   => {
            max_concurrent_streams  => $self->{max_concurrent_streams},
            initial_window_size     => $self->{initial_window_size},
            max_frame_size          => $self->{max_frame_size},
            enable_push             => $self->{enable_push},
            enable_connect_protocol => $self->{enable_connect_protocol},
            max_header_list_size    => $self->{max_header_list_size},
        },
        h2_rst_rate_limit => $self->{h2_rst_rate_limit},
    );
}

# =============================================================================
# HTTP/2 Session Wrapper
# =============================================================================

package PAGI::Server::Protocol::HTTP2::Session;
use strict;
use warnings;
use Scalar::Util qw(weaken);

our $VERSION = '0.003000';

sub new {
    my ($class, %args) = @_;

    my $self = bless {
        protocol    => $args{protocol},
        on_request  => $args{on_request},
        on_body     => $args{on_body},
        on_close    => $args{on_close},
        on_header_overflow => $args{on_header_overflow},
        on_frame_sent      => $args{on_frame_sent},
        on_nghttp2_error   => $args{on_nghttp2_error},
        on_invalid_frame   => $args{on_invalid_frame},
        on_goaway          => $args{on_goaway},
        settings    => $args{settings},
        h2_rst_rate_limit => $args{h2_rst_rate_limit},
        streams     => {},  # stream_id => { headers => [], pseudo => {}, ... }
        nghttp2     => undef,
    }, $class;

    weaken($self->{protocol});

    $self->_init_nghttp2_session;

    return $self;
}

sub _init_nghttp2_session {
    my ($self) = @_;

    my $weak_self = $self;
    weaken($weak_self);

    my $rl = $self->{h2_rst_rate_limit};

    $self->{nghttp2} = Net::HTTP2::nghttp2::Session->new_server(
        callbacks => {
            on_begin_headers => sub {
                my ($stream_id, $type, $flags) = @_;
                return 0 unless $weak_self;

                # The highest peer stream this session has taken up, which is
                # what a GOAWAY has to name (RFC 9113 section 6.8). Recorded
                # here rather than at dispatch because a stream the server
                # only answers with a synthesized error (431, 501, 413) was
                # still acted on.
                $weak_self->{last_stream_id} = $stream_id
                    if $stream_id > ($weak_self->{last_stream_id} // 0);

                # HEADERS frame: the first block on a stream establishes the
                # request accumulator (as before). A LATER HEADERS block on
                # an already-established stream (request trailers, RFC 9113
                # section 8.1) must never reinitialize the committed
                # request -- it accumulates into a separate {pending}
                # sub-block instead, which on_frame_recv classifies by
                # $frame->{headers_category} once the block is complete.
                if (!defined $type || $type == Net::HTTP2::nghttp2::NGHTTP2_HEADERS()) {
                    my $existing = $weak_self->{streams}{$stream_id};
                    if ($existing) {
                        $existing->{pending} = {
                            headers          => [],
                            pseudo           => {},
                            header_list_size => 0,
                        };
                    } else {
                        $weak_self->{streams}{$stream_id} = {
                            headers          => [],
                            pseudo           => {},
                            header_list_size => 0,
                        };
                    }
                }
                return 0;
            },

            on_header => sub {
                my ($stream_id, $name, $value, $flags) = @_;
                return 0 unless $weak_self;

                my $stream = $weak_self->{streams}{$stream_id};
                return 0 unless $stream;

                # Accumulate into the pending (trailer) block when one is
                # in progress; otherwise into the main (request) block.
                my $block = $stream->{pending} || $stream;

                # Once the REQUEST block has been marked oversized (below),
                # discard further fields for it instead of accumulating:
                # HPACK decoding keeps running (nghttp2 already decoded and
                # handed us this field), so dynamic-table state stays
                # consistent, but PAGI stops storing fields for a block it
                # will never dispatch. The overflow itself is reported as a
                # 431 once the HEADERS frame commits (on_frame_recv), not
                # here.
                if (!$stream->{pending} && $stream->{oversized}) {
                    return 0;
                }

                # RFC 7541: header entry size = name_len + value_len + 32
                $block->{header_list_size} += length($name) + length($value) + 32;
                if ($block->{header_list_size} > $weak_self->{settings}{max_header_list_size}) {
                    if ($stream->{pending}) {
                        # Trailer block overflow: unchanged behavior --
                        # PAGI defines no request-trailer error path, so
                        # abort the stream outright.
                        delete $stream->{pending};
                        return Net::HTTP2::nghttp2::NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE();
                    }
                    # REQUEST block overflow (RFC 9113 section 10.5.1 / Go
                    # net/http2 style): do NOT abort the callback -- a bare
                    # abort here turns into a client-visible RST_STREAM
                    # with no :status at all. Let HPACK decoding finish
                    # instead, and mark the stream for a real 431 response
                    # (synthesized by on_frame_recv once the HEADERS frame
                    # commits) rather than dispatching it.
                    $stream->{oversized} = 1;
                    return 0;
                }

                # Pseudo-headers start with ':'
                if ($name =~ /^:/) {
                    $block->{pseudo}{$name} = $value;
                } else {
                    push @{$block->{headers}}, [$name, $value];
                }
                return 0;
            },

            on_frame_recv => sub {
                my ($frame) = @_;
                return 0 unless $weak_self;

                my $stream_id = $frame->{stream_id};
                my $type = $frame->{type};
                my $flags = $frame->{flags};

                # HEADERS frame = a request headers block completed
                if ($type == Net::HTTP2::nghttp2::NGHTTP2_HEADERS()) {
                    my $stream = $weak_self->{streams}{$stream_id};

                    # Reject HEADERS on a stream where client already sent END_STREAM
                    if ($stream && $stream->{client_end_stream}) {
                        delete $stream->{pending};
                        return Net::HTTP2::nghttp2::NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE();
                    }

                    my $category = $frame->{headers_category};

                    # NGHTTP2_HCAT_HEADERS on an already-established stream
                    # is a later ordinary HEADERS block -- request trailers.
                    # The initial request is already committed on $stream;
                    # this block was accumulated into {pending} by
                    # on_begin_headers/on_header above.
                    if ($stream
                        && defined $category
                        && $category == Net::HTTP2::nghttp2::NGHTTP2_HCAT_HEADERS()) {

                        my $trailer = delete $stream->{pending};
                        $trailer //= { headers => [], pseudo => {}, header_list_size => 0 };

                        # RFC 9113 section 8.1: pseudo-header fields are
                        # forbidden in trailers -- malformed, close the stream.
                        if (%{$trailer->{pseudo}}) {
                            return Net::HTTP2::nghttp2::NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE();
                        }

                        # PAGI defines no request-trailer receive event yet
                        # (tracked separately) -- discard the fields.

                        my $end_stream = $flags & Net::HTTP2::nghttp2::NGHTTP2_FLAG_END_STREAM();
                        if ($end_stream) {
                            $stream->{client_end_stream} = 1;
                            # Deliver body completion exactly as the
                            # DATA+END_STREAM arm below does: END_STREAM rode
                            # the trailer HEADERS, not DATA, so the original
                            # request's body_complete must still fire.
                            if ($weak_self->{on_body}) {
                                $weak_self->{on_body}->($stream_id, '', 1);
                            }
                        }

                        return 0;
                    }

                    # REQUEST header block exceeded max_header_list_size
                    # (marked by on_header above): do not dispatch. Instead
                    # of deleting the stream entry outright, leave it in
                    # place -- on_begin_headers still needs it to classify
                    # a later trailer HEADERS block as {pending} rather
                    # than a second request, and on_stream_close still
                    # needs it for its ordinary cleanup. Only the
                    # partially-accumulated fields are dropped here to
                    # bound memory.
                    if ($stream && $stream->{oversized}) {
                        my $end_stream = $flags & Net::HTTP2::nghttp2::NGHTTP2_FLAG_END_STREAM();
                        $stream->{client_end_stream} = 1 if $end_stream;
                        $stream->{headers} = [];
                        $stream->{pseudo}  = {};

                        if ($weak_self->{on_header_overflow}) {
                            $weak_self->{on_header_overflow}->($stream_id);
                        }
                        return 0;
                    }

                    if ($stream && $weak_self->{on_request}) {
                        my $headers = $stream->{headers};
                        my $pseudo  = $stream->{pseudo};

                        # Convert :authority pseudo-header to host header
                        # (RFC 9113 Section 8.3.1: :authority takes precedence)
                        if (defined $pseudo->{':authority'}) {
                            my $authority = $pseudo->{':authority'};
                            my $found_host = 0;
                            for my $h (@$headers) {
                                if ($h->[0] eq 'host') {
                                    $h->[1] = $authority;
                                    $found_host = 1;
                                    last;
                                }
                            }
                            push @$headers, ['host', $authority] unless $found_host;
                        }

                        # Normalize multiple cookie headers into one
                        # (matches HTTP/1.1 behavior in HTTP1.pm)
                        my @cookie_values;
                        my @non_cookie;
                        for my $h (@$headers) {
                            if ($h->[0] eq 'cookie') {
                                push @cookie_values, $h->[1];
                            } else {
                                push @non_cookie, $h;
                            }
                        }
                        if (@cookie_values > 1) {
                            push @non_cookie, ['cookie', join('; ', @cookie_values)];
                            @$headers = @non_cookie;
                        }

                        my $end_stream = $flags & Net::HTTP2::nghttp2::NGHTTP2_FLAG_END_STREAM();

                        # Track that client has finished sending on this stream
                        if ($end_stream) {
                            $stream->{client_end_stream} = 1;
                        }

                        $weak_self->{on_request}->(
                            $stream_id,
                            $pseudo,
                            $headers,
                            !$end_stream,  # has_body = not END_STREAM
                        );
                    }
                }

                # DATA frame with END_STREAM = body complete
                if ($type == Net::HTTP2::nghttp2::NGHTTP2_DATA()) {
                    my $end_stream = $flags & Net::HTTP2::nghttp2::NGHTTP2_FLAG_END_STREAM();
                    if ($end_stream) {
                        my $stream = $weak_self->{streams}{$stream_id};
                        $stream->{client_end_stream} = 1 if $stream;
                        if ($weak_self->{on_body}) {
                            $weak_self->{on_body}->($stream_id, '', 1);
                        }
                    }
                }

                # nghttp2's close callback alone cannot distinguish an
                # inbound RST_STREAM(NO_ERROR) from successful completion.
                if ($type == 3) {  # RST_STREAM, RFC 9113 section 6.4
                    my $stream = $weak_self->{streams}{$stream_id};
                    $stream->{peer_reset} = 1 if $stream;
                }

                # GOAWAY frame = the peer is ending the connection itself, so
                # whatever nghttp2 said about the peer's frames on the way is
                # not why the session ended. The connection needs that fact to
                # name the ending (Connection.pm, _h2_process_data).
                if ($type == Net::HTTP2::nghttp2::NGHTTP2_GOAWAY()) {
                    $weak_self->{on_goaway}->() if $weak_self->{on_goaway};
                }

                return 0;
            },

            on_data_chunk_recv => sub {
                my ($stream_id, $data, $flags) = @_;
                return 0 unless $weak_self;

                # Reject DATA on a stream where client already sent END_STREAM
                my $stream = $weak_self->{streams}{$stream_id};
                if ($stream && $stream->{client_end_stream}) {
                    return Net::HTTP2::nghttp2::NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE();
                }

                if ($weak_self->{on_body}) {
                    # END_STREAM comes in frame_recv, not here
                    $weak_self->{on_body}->($stream_id, $data, 0);
                }
                return 0;
            },

            on_frame_send => sub {
                my ($frame) = @_;
                return 0 unless $weak_self && $weak_self->{on_frame_sent};
                $weak_self->{on_frame_sent}->(
                    $frame->{stream_id}, $frame->{type}, $frame->{flags});
                return 0;
            },

            # nghttp2 parses the peer's frames, so when the peer breaks HTTP/2
            # it is nghttp2 that knows which rule was broken. These two hand
            # that over: on_invalid_frame_recv names a frame nghttp2 rejected,
            # on_error carries a human-readable diagnostic. Both are reports,
            # not decisions -- nghttp2 has already chosen the RST_STREAM or
            # GOAWAY the violation calls for.
            on_invalid_frame_recv => sub {
                my ($frame, $lib_error_code) = @_;
                return 0 unless $weak_self && $weak_self->{on_invalid_frame};
                $weak_self->{on_invalid_frame}->(
                    $frame->{stream_id}, $frame->{type}, $lib_error_code);
                return 0;
            },

            on_error => sub {
                my ($lib_error_code, $message) = @_;
                return 0 unless $weak_self && $weak_self->{on_nghttp2_error};
                $weak_self->{on_nghttp2_error}->($lib_error_code, $message);
                return 0;
            },

            on_stream_close => sub {
                my ($stream_id, $error_code) = @_;
                return 0 unless $weak_self;

                if ($weak_self->{on_close}) {
                    $weak_self->{on_close}->($stream_id, $error_code);
                }

                # Clean up stream state
                delete $weak_self->{streams}{$stream_id};
                return 0;
            },
        },
        (defined $rl
            ? (stream_reset_burst => $rl->{burst}, stream_reset_rate => $rl->{rate})
            : ()),
    );

    # Send initial SETTINGS
    $self->{nghttp2}->send_connection_preface(%{$self->{settings}});
}

=head2 feed

    my $consumed = $session->feed($data);

Feed incoming data to the HTTP/2 session. Returns bytes consumed.

=cut

sub feed {
    my ($self, $data) = @_;
    return $self->{nghttp2}->mem_recv($data);
}

=head2 extract

    my $data = $session->extract;
    my $data = $session->extract($max_bytes);

Extract outgoing data from the session. Returns bytes to send. With
C<$max_bytes>, returns at most that many; the rest stays queued in the
session for a later call.

=cut

sub extract {
    my ($self, $max_bytes) = @_;
    return defined $max_bytes ? $self->{nghttp2}->mem_send($max_bytes) : $self->{nghttp2}->mem_send;
}

=head2 want_read

    if ($session->want_read) { ... }

Check if session wants to read.

=cut

sub want_read {
    my ($self) = @_;
    return $self->{nghttp2}->want_read;
}

=head2 want_write

    if ($session->want_write) { ... }

Check if session has data to write.

=cut

sub want_write {
    my ($self) = @_;
    return $self->{nghttp2}->want_write;
}

=head2 submit_response

    $session->submit_response($stream_id,
        status  => 200,
        headers => [['content-type', 'text/html']],
        body    => $body,
    );

Submit a response on a stream. C<body> can be a string (sent as single
response) or a coderef for streaming.

=cut

sub submit_response {
    my ($self, $stream_id, %args) = @_;
    return $self->{nghttp2}->submit_response($stream_id, %args);
}

=head2 submit_response_streaming

    $session->submit_response_streaming($stream_id,
        status        => 200,
        headers       => [['content-type', 'text/event-stream']],
        data_callback => sub {
            my ($stream_id, $max_len) = @_;
            return ($chunk, $is_eof);
        },
    );

Submit a streaming response with a data provider callback.

=cut

sub submit_response_streaming {
    my ($self, $stream_id, %args) = @_;
    return $self->{nghttp2}->submit_response($stream_id,
        status        => $args{status},
        headers       => $args{headers},
        data_callback => $args{data_callback},
        callback_data => $args{callback_data},
    );
}

=head2 resume_stream

    $session->resume_stream($stream_id);

Resume a deferred stream after data becomes available.

=cut

sub resume_stream {
    my ($self, $stream_id) = @_;
    return $self->{nghttp2}->resume_stream($stream_id);
}

=head2 submit_trailer

    $session->submit_trailer($stream_id, headers => [['x-checksum', 'abc']]);

Submit the trailing HEADERS block for a response (design section 8.3):
queues C<NGHTTP2_FLAG_END_STREAM> on a HEADERS frame after any already-queued
DATA, completing a response whose data provider reserved END_STREAM for the
trailers (a three-value C<($chunk, $eof, $no_end_stream)> data-callback
return). C<headers> defaults to C<[]> for a declared-but-empty trailer
block. Throws (via the underlying C<Net::HTTP2::nghttp2::Session>) on a
malformed tuple or a pseudo-header name. An unknown or already-gone stream
id does not throw -- it returns a falsy nghttp2 status; C<stream_id == 0> is
the one id nghttp2 rejects with an immediate croak (invalid argument).

=cut

sub submit_trailer {
    my ($self, $stream_id, %args) = @_;
    return $self->{nghttp2}->submit_trailer($stream_id, headers => $args{headers} // []);
}

=head2 submit_data

    $session->submit_data($stream_id, $data, $eof);

Push data directly onto a stream. Used for WebSocket frame delivery
over HTTP/2 where frames are sent as DATA payloads.

=cut

sub submit_data {
    my ($self, $stream_id, $data, $eof) = @_;
    return $self->{nghttp2}->submit_data($stream_id, $data, $eof);
}

=head2 terminate

    $session->terminate($error_code);

Terminate the session with GOAWAY.

=cut

sub terminate {
    my ($self, $error_code) = @_;
    $error_code //= 0;  # NO_ERROR
    return $self->{nghttp2}->terminate_session($error_code);
}

=head2 graceful_shutdown

    $session->graceful_shutdown;

Queue a C<GOAWAY> announcing an orderly shutdown, naming the highest
peer-initiated stream this session took up and C<NO_ERROR> as the reason.
The caller flushes it like any other queued frame.

Unlike C<terminate>, which puts nothing on the wire, this tells the peer where
the server stopped: RFC 9113 section 6.8 has it read the last stream id to
learn which of its requests were never acted on and may safely be retried
elsewhere. It does not itself keep the connection open: what the streams at or
below that id get to finish is the server's shutdown drain, which leaves a
connection with work in flight alone until its last stream ends or
C<shutdown_timeout> expires.

=cut

sub graceful_shutdown {
    my ($self) = @_;
    return $self->{nghttp2}->submit_goaway(
        last_stream_id => $self->{last_stream_id} // 0);
}

=head2 submit_rst_stream

    $session->submit_rst_stream($stream_id, $error_code);

Reset a single stream with RST_STREAM, leaving the rest of the session
untouched. C<$error_code> is an RFC 9113 section 7 error code (for example
C<2>, INTERNAL_ERROR).

Used by the server's HTTP/2 dispatch to abort a stream whose response was
left started but incomplete -- the application returned early or threw after
C<http.response.start>, so there is no honest way to finish the body.

=cut

sub submit_rst_stream {
    my ($self, $stream_id, $error_code) = @_;
    return $self->{nghttp2}->submit_rst_stream($stream_id, $error_code);
}

# Available to the connection during on_close, before stream removal.
sub _peer_reset {
    my ($self, $stream_id) = @_;
    my $stream = $self->{streams}{$stream_id};
    return $stream && $stream->{peer_reset};
}

=head2 get_stream_remote_close

    my $finished = $session->get_stream_remote_close($stream_id);

True once the client has finished its half of this stream, false while it may
still send on it, and C<undef> when the session no longer has the stream. The
server asks it to tell a response that outran its request from one that did
not: only the first has a request half left to abandon (RFC 9113 section 8.1).

=cut

sub get_stream_remote_close {
    my ($self, $stream_id) = @_;
    return $self->{nghttp2}->get_stream_remote_close($stream_id);
}

1;

__END__

=head1 HTTP/2 vs HTTP/1.1

Key differences that affect PAGI integration:

=over 4

=item * Multiplexing - Multiple concurrent requests on one TCP connection

=item * Binary Framing - nghttp2 handles all framing; PAGI feeds/extracts bytes

=item * Header Compression - HPACK is built into nghttp2

=item * Flow Control - Per-stream and connection-level, via streaming callbacks

=back

=head1 SEE ALSO

L<Net::HTTP2::nghttp2>, L<PAGI::Server::Protocol::HTTP1>

=cut
