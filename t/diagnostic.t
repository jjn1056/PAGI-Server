use v5.24;
use warnings;
use Test2::V0;
use FindBin;
use lib "$FindBin::Bin/lib";
use PAGITest::Diagnostic ();
use PAGI::Server::_Diagnostic ();

subtest 'a failed conversion preserves the caller and ignores the nested error' => sub {
    my $inner = Local::Broken->new;
    my $outer = Local::Broken->new($inner);
    local $@ = $outer;
    my $text = PAGI::Server::_Diagnostic::text($@);
    my $after = $@;
    is $text, '[unprintable Local::Broken]';
    is $after, exact_ref($outer);
    is [$outer->{calls}, $inner->{calls}], [1, 0];
};

subtest 'a successful conversion preserves text and the enclosing exception' => sub {
    my $message = "caf\x{e9} \x{2603}\nmore\n";
    my $error = Local::StringifyOnce->new($message);
    local $@ = $error;
    my $text = PAGI::Server::_Diagnostic::text($@);
    my $after = $@;
    is $text, $message;
    is $after, exact_ref($error);
    is $error->{calls}, 1;
};

done_testing;
