package PAGI::Server::XS;
use strict;
use warnings;
our $VERSION = '0.002';
require XSLoader;
XSLoader::load(__PACKAGE__, $VERSION);
1;

=head1 NAME

PAGI::Server::XS - Optional HTTP response header validation for PAGI::Server

=head1 USAGE

Install alongside a compatible L<PAGI::Server> and set C<PAGI_SERVER_XS=1>
before startup. The server uses Perl by default. This module supplies a
private validation helper and has no public application API.

=cut
