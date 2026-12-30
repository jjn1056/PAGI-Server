package PAGI::Server::_Diagnostic;

use v5.24;
use warnings;

our $VERSION = '0.003000';

# Copy first. The caller may have passed $@ itself.
sub text {
    my ($error) = @_;
    local $@;
    return eval { "$error" } // '[unprintable ' . ref($error) . ']';
}

1;
