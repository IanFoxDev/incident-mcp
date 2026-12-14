# Serving

## On a laptop: stdio

The MCP client starts the server as a child process and talks to it over stdin
and stdout:

```sh
incident-mcp serve -config incident-mcp.yaml
```

The audit log goes to stderr, which the client keeps in its server log, unless
`audit.file` names a file.

## Next to the systems: HTTP

When the databases and brokers are reachable only from inside a cluster, run the
server there and let clients connect over the network:

```sh
incident-mcp serve -http -config incident-mcp.yaml
```

```yaml
http:
  listen: ":8080"
  tokens:
    - name: oncall-anna       # the client in the audit log
      token: ${TOKEN_ONCALL_ANNA}
    - name: triage-bot
      token: ${TOKEN_TRIAGE_BOT}
```

- MCP is served at `/mcp` (streamable HTTP) to requests with
  `Authorization: Bearer <token>`; anything else gets 401.
- Tokens are at least 32 characters (`openssl rand -hex 16`), and no two are the
  same. Give each person and each agent its own: the token's name is how the
  audit log says who asked.
- A request with an unknown token is written to the audit log with the client's
  address.
- A session belongs to the token that opened it; another token cannot use it.
- `/healthz` answers `ok` without a token, for liveness probes.
- The server speaks plain HTTP. Put TLS in front of it (an ingress, a service
  mesh) when the network between the client and the server is not trusted.

## The audit log

One JSON object per line, written before the result is returned. If the line
cannot be written, the result is withheld and the call fails.

```json
{"time":"2026-12-14T10:31:02Z","client":"oncall-anna","agent":"claude-code 2.1.0","tool":"pg_blocking","args":{},"rows":3,"bytes":1840,"masked":0,"duration_ms":41}
```

| Field | Meaning |
|---|---|
| `client` | `stdio`, the name of the token over HTTP, or `unknown` for a refused token |
| `agent` | what the MCP client said it is when it connected; the client says it about itself, `client` is what was checked |
| `args` | the arguments as the agent sent them |
| `rows`, `bytes` | how much the agent got |
| `masked` | how many values were masked in the result |
| `error` | why the call failed, masked like a result |
