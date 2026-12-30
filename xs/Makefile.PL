use strict;
use warnings;
use ExtUtils::MakeMaker;

WriteMakefile(
    NAME             => 'PAGI::Server::XS',
    VERSION_FROM     => 'lib/PAGI/Server/XS.pm',
    ABSTRACT_FROM    => 'lib/PAGI/Server/XS.pm',
    MIN_PERL_VERSION => '5.024',
    LICENSE          => 'artistic_2',
    TEST_REQUIRES    => { 'Test::More' => 0 },
    XS               => { 'XS.xs' => 'XS.c' },
);
