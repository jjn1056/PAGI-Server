use strict;
use warnings;
use Test2::V0;

use PAGI::Server::Runner;

sub server_for {
    my $runner = PAGI::Server::Runner->new(@_);
    $runner->{app} = sub { };
    return $runner->load_server;
}

my $have_json = eval { require Cpanel::JSON::XS; 1 };
is(server_for(env => 'production')->{log_format}, $have_json ? 'json' : 'text',
    'production defaults to JSON when the encoder is available');
ok(!defined server_for(env => 'production')->{access_log}, 'production disables access logging');
for my $name (qw(development none staging Production)) {
    my $server = server_for(env => $name);
    is($server->{log_format}, 'text', "$name defaults to text");
    is(fileno($server->{access_log}), fileno(STDERR), "$name logs requests to STDERR");
}
ok(!defined server_for(env => 'staging', no_access_log => 1)->{access_log},
    '--no-access-log disables access logging in staging');

is(server_for(env => 'production', server_options => { log_format => 'text' })->{log_format},
    'text', 'an explicit --log-format wins in production');
my %json = (env => 'development', server_options => { log_format => 'json' });
if ($have_json) {
    is(server_for(%json)->{log_format}, 'json', 'an explicit --log-format wins in development');
}
else {
    like(dies { server_for(%json) }, qr/requires Cpanel::JSON::XS/,
        'an explicit JSON format needs the encoder');
}

done_testing;
