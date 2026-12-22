# Security

**Assumption:** the service runs on a trusted home network. It has no authentication, encryption or
per-client rate limit. To reach it from elsewhere, use a VPN or put a reverse proxy with TLS,
authentication and rate limiting in front of it.

| Risk | Measure |
|---|---|
| SQL injection | Values are always bound parameters; the only inlined value is a range-checked number |
| Overload | Limited concurrent queries, a time limit that aborts running SQL, `503` when full |
| Tampering with data | The API opens the database read-only |
| Leaking internals | Clients get general messages; details go to the log |
| Hostile feed or download | HTTPS, timeouts, 64 MB feed limit, archive checked before use |
| Cross-site access | No CORS headers, so browsers block other sites from reading responses |
| Secrets | Only an optional NATS login, in `OVAPI_NATS_URL`. It is not logged, and `.env` is ignored by git |
| Remote control | Anyone who can publish to the NATS server can hibernate the API. Give NATS a login if others can reach it |

## Known gaps

- The web page loads Tailwind, and `/docs` and `/redoc` load their viewers, from public CDNs without integrity
  checks, as in Python. The JSON API does not depend on them.
- There is no limit on slow or idle connections; a reverse proxy should provide that.

Run `cargo audit` regularly.
