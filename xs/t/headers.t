use strict;
use warnings;
use Test::More;
use PAGI::Server::XS;
sub valid { PAGI::Server::XS::_valid_start($_[0]) }
my $h = [['X-A',''],['X-A',"a\t b\xff"],['sErVeR','custom'],['CONTENT-LENGTH',5]];
ok valid($h), 'ordinary list with repeated fields and numeric length';
ok !valid([@$h,['Content-Length',5]]), 'duplicate length';
for my $v ('','+1','-1','1, 1',"1\n",'1.0') {
    ok !valid([['Content-Length',$v]]), 'invalid framing';
}
for my $bad (undef, {}, [undef], [[]], [['a']], [['a','b','c']], [['',1]], [['a',[]]],
             [['b',undef]], [["x\0a",'b']], [['a',"x\r\ny"]], [['a',"\x{100}"]],
             [['a',' b']], [['x',"v\t"]], [['x',"v\x7f"]]) {
    ok !valid($bad), 'invalid input falls back';
}
my @sparse;
$sparse[1]=['x','y'];
ok !valid(\@sparse), 'sparse array';
my $wide="\xff";
utf8::upgrade($wide);
ok !valid([['x',$wide]]), 'flagged Latin-1 handled in Perl';
ok valid([]), 'no headers';
$h->[1][1]="changed\n";
ok !valid($h), 'revalidate mutated input';
ok !PAGI::Server::XS->can('_encode_fields'), 'no native serializer';
{
    package Magic;
    sub TIEARRAY { bless {},shift }
    sub FETCHSIZE { die 'unexpected FETCHSIZE' }
    sub FETCH { die 'unexpected FETCH' }
}
tie my @tied,'Magic';
ok !valid(\@tied), 'no tied fetch';
ok !valid([\@tied]), 'no tied tuple fetch';

# Exercise the complete octet range, including NUL and signed-char edges.
for my $n (0..255) {
    my $c = chr $n;
    my $token = $c =~ /[!#\$%&'*+\-.^_`|~0-9A-Za-z]/;
    my $visible = $n >= 33 && $n != 127;
    is !!valid([[$c, 'v']]), !!$token, "name byte $n";
    is !!valid([['x', $c]]), !!$visible, "edge byte $n";
    is !!valid([['x', "a${c}b"]]), !!($visible || $n == 9 || $n == 32),
        "interior byte $n";
    is !!valid([['CoNtEnT-LeNgTh', $c]]), !!($n >= 48 && $n <= 57),
        "length byte $n";
}
done_testing;
