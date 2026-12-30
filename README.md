# Kubernetes driver for Kosh

Browse [Kubernetes](https://kubernetes.io/docs/reference/using-api/api-concepts/) from [Kosh](https://github.com/koshdb/kosh) using a read-only Rust worker.

## Connect

Enter the API server host and a single namespace. The default namespace is `default`. Leave the username empty and put a bearer token with the required list permissions in the token field. The default HTTPS port is 6443. Use a certificate trusted by your system. The driver rejects redirects and allows unencrypted HTTP only on loopback with TLS explicitly disabled.

Open a resource in the explorer to page through results, or run a console command.

| Command | Result |
| --- | --- |
| `LIST pods` | Pod names, readiness and status |
| `LIST services` | Service types and addresses |
| `LIST deployments` | Ready, updated and available replicas |
| `LIST statefulsets` | Replica readiness |
| `LIST jobs` | Completion status and age |

Connecting checks `/version`. Browsing requests server-rendered Table responses with `includeObject=None`. The worker does not load a kubeconfig, fetch Secrets or follow object links. Use Next for subsequent pages. A continuation token may expire on the server. Refresh the first page to restart the listing.

The profile shares a single HTTP client across tabs. Reads run one at a time. Each response is limited to 2 MiB and each page to 500 rows. Reduce the page size if a response is too large. After two minutes of inactivity the default settings release the client. Change `browser_idle_secs` in the connection options to adjust that interval.

## Develop

Use stable Rust and the checked-in lockfile. The [resource adapter](src/service_driver/resources/kubernetes.rs) is the source shared with [Kosh drivers](https://github.com/koshdb/drivers). The executable speaks the Kosh driver protocol over standard input and output.

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
```

Tests run the worker with a private loopback server, temporary ports and synthetic responses. They need no Kubernetes account. The driver is licensed under [Apache 2.0](LICENSE).
