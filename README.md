## rusty

`rusty` is a forward HTTP proxy that speaks HTTP/1.1, HTTP/2, and HTTP/3.

### Quick start

```bash
cargo run -- --port 8080
```

By default the proxy binds to `0.0.0.0`. Use `--host` to bind to a specific IP.

### Features

- HTTP/1.1 and HTTP/2 over TCP (Hyper-based)
- HTTP/3 over QUIC (Quinn + h3) with an ephemeral self-signed TLS certificate
- CONNECT tunneling for HTTPS traffic
- Hop-by-hop proxy headers are stripped to avoid leaking proxy information

When the proxy starts it prints the QUIC certificate (PEM) and SHA-256 fingerprint.
Clients using HTTP/3 must either trust this certificate or disable certificate
verification (for example `curl --insecure --http3`).
