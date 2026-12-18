package PAGI::Server::_Registration;

use strict;
use warnings;
use Scalar::Util qw(weaken);

our $VERSION = '0.003000';

# The owner keeps the callback. Keeping a registration must not keep the
# other callbacks alive, and dropping it must not cancel a subscription.
sub new {
    my ($class, $callbacks, $id, $cb) = @_;
    return bless {}, $class unless $callbacks;   # already terminal
    $callbacks->{$id} = $cb;
    my $self = bless { id => $id }, $class;
    weaken($self->{callbacks} = $callbacks);
    return $self;
}

sub remove {
    my ($self) = @_;
    my $callbacks = delete $self->{callbacks} or return;
    delete $callbacks->{$self->{id}};
    return;
}

1;
