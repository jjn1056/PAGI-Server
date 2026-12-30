package PAGITest::Diagnostic;

use v5.24;
use warnings;

package Local::Broken {
    use overload
        bool => sub { 1 },
        '""' => sub {
            ++$_[0]{calls};
            die $_[0]{inner} if defined $_[0]{inner};
            die "formatter died\n";
        },
        fallback => 1;

    sub new { bless { calls => 0, inner => $_[1] }, $_[0] }
}

package Local::StringifyOnce {
    use overload
        bool => sub { 1 },
        '""' => sub {
            die "second conversion\n" if $_[0]{calls}++;
            return $_[0]{message};
        },
        fallback => 1;

    sub new { bless { calls => 0, message => $_[1] }, $_[0] }
}

# A synchronous throw reaches the server without passing through Future.
package Local::SyncBroken {
    use overload '""' => sub { die "formatter died\n" }, fallback => 1;
    sub new { bless {}, shift }
}

1;
