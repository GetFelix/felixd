# felixd-http

An executor service (#382) that performs a workload's calls to the web
(GetFelix/felixd#455): `felixd:http/get@0.1.0` (`GET`, `HEAD`) and
`felixd:http/fetch@0.1.0` (`POST`, `PUT`, `PATCH`, `DELETE`). It runs on a node
under its own user, holds the credentials, and the agent reaches it with
`--executor-service felixd:http/get@0.1.0=<socket>` and the same for `fetch`.
The agent itself never opens a connection to the outside.

A workload may call only what a name in its spec is bound to (#454). The
service checks again what it can without the spec: the target's form, the
method for the kind, the headers a request may set, the credential's targets
and tenants, and every address the host resolves to. It refuses loopback,
link-local, private, unique-local, multicast, unspecified and reserved
addresses, IPv4 written as IPv6, and the cluster's own; `private` allows
private and unique-local ones for the targets it lists. Redirects are not
followed, proxy variables are not read, and compressed answers are passed on
as they came.

A credential's secret is read from its file at each call and sent in its
header to its targets, for its tenants, over TLS only. An answer that holds
the secret is refused, and nothing of it is recorded.

See `docs/operating.md`, "Web calls", for the configuration and what each
failure is answered.
