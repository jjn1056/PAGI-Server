# PAGI::Server::XS

Optional native validation of HTTP response start headers for PAGI::Server.
Build with a C compiler and Perl development headers. From this directory run

```sh
perl Makefile.PL
make
make test
```

Install with `make install` or use the local build for a server checkout.

```sh
export PERL5LIB="$PWD/blib/lib:$PWD/blib/arch:${PERL5LIB:-}"
export PAGI_SERVER_XS=1
```

Set the variable before starting a compatible server. Leave it unset to
use Perl. Explicit opt-in requires the extension to load successfully.
This option works independently of Future::XS.

The private helper checks plain arrays of header pairs containing ordinary
byte strings or integers. It checks HTTP token names, field bytes and edge
whitespace, and at most one decimal Content-Length. A false result requires
the server to run the full reference checks. Perl handles unsupported data
including tied arrays and Unicode-flagged strings, preserves the original
diagnostics, and owns event sequencing, framing and serialization.
