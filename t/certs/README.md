# Local TLS test fixtures

The server presents a self-signed certificate for `localhost`. Tests that
require a client certificate trust `Test CA`, which signs `Test Client`.
These keys are public test data. Use them only for local tests.

To renew the three certificates for another ten years, run these commands
from `t/certs`. They reuse the test keys and the client signing request.
The last signing command also advances `ca.srl`.

```sh
openssl req -new -x509 -key ca.key -sha256 -days 3650 -subj '/CN=Test CA' -out ca.crt
openssl req -new -x509 -key server.key -sha256 -days 3650 -subj '/CN=localhost' -out server.crt
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAserial ca.srl -sha256 -days 3650 -out client.crt
openssl verify -purpose sslclient -CAfile ca.crt client.crt
openssl verify -purpose sslserver -verify_hostname localhost -CAfile server.crt server.crt
```

From the repository root, run `prove -l t/08-tls.t t/87-write-guard-tls.t`.
