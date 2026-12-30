use strict;
use warnings;
use Test::More;
use PAGI::Server::EventValidator ();

my $xs = ($ENV{PAGI_SERVER_XS} // '') eq '1';
is !!PAGI::Server::EventValidator::HEADER_XS(), $xs, 'requested validation mode';
my $calls = 0;
my $native = PAGI::Server::XS->can('_valid_start');
my $check = sub {
    PAGI::Server::EventValidator::validate_http_send({
        type => 'http.response.start', status => 200, headers => $_[0],
    });
};
{
    no warnings 'redefine';
    local *PAGI::Server::XS::_valid_start = sub { ++$calls; $native->(@_) };
    my $h = [['Content-Length', 5], ['x', 'safe']];
    $check->($h);
    is $calls, 0 + $xs, 'native helper called only when requested';
    $h->[0][1] = 'bad';
    $h->[1][1] = "secret\r";
    eval { $check->($h) };
    like $@, qr/\Ahttp\.response\.start header 1 \('x'\): value contains CR .*offset 6\n\z/,
        'later unsafe bytes take priority over bad framing';
    unlike $@, qr/secret/, 'header value redacted';
    $h->[1][1] = 'safe';
    eval { $check->($h) };
    like $@, qr/content-length must be one decimal number/, 'framing still checked';
    my $latin = "\xff";
    utf8::upgrade($latin);
    $check->([['x', $latin]]);
    ok utf8::is_utf8($latin), 'flagged Latin-1 accepted without mutating the caller';
}
done_testing;
