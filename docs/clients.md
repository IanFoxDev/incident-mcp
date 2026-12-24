# Connecting a client

Two ways, as in [serving.md](serving.md): the client starts the server on your
machine (stdio), or the server runs next to the systems and the client connects
over HTTP with a token.

## Claude Code

Over HTTP:

```sh
claude mcp add --transport http incident https://incident-mcp.internal/mcp \
  --header "Authorization: Bearer $INCIDENT_MCP_AUTH"
```

Over stdio, with the image:

```sh
claude mcp add incident -- docker run -i --rm \
  -v "$PWD/incident-mcp.yaml:/etc/incident-mcp.yaml:ro" \
  -e ORDERS_PG_PASSWORD \
  ghcr.io/ianfoxdev/incident-mcp:0.3 serve -config /etc/incident-mcp.yaml
```

Or in `.mcp.json` at the root of a repository, shared with the team; Claude Code
replaces `${NAME}` with the environment variable:

```json
{
  "mcpServers": {
    "incident": {
      "type": "http",
      "url": "https://incident-mcp.internal/mcp",
      "headers": { "Authorization": "Bearer ${INCIDENT_MCP_AUTH}" }
    }
  }
}
```

## Cursor

`.cursor/mcp.json` in the project, or `~/.cursor/mcp.json` for every project.
Cursor writes environment variables as `${env:NAME}`, and the variable has to be
set where Cursor itself starts, not only in a terminal:

```json
{
  "mcpServers": {
    "incident": {
      "url": "https://incident-mcp.internal/mcp",
      "headers": { "Authorization": "Bearer ${env:INCIDENT_MCP_AUTH}" }
    }
  }
}
```

Over stdio:

```json
{
  "mcpServers": {
    "incident": {
      "command": "docker",
      "args": ["run", "-i", "--rm",
               "-v", "${userHome}/incident-mcp.yaml:/etc/incident-mcp.yaml:ro",
               "-e", "ORDERS_PG_PASSWORD",
               "ghcr.io/ianfoxdev/incident-mcp:0.3", "serve", "-config", "/etc/incident-mcp.yaml"],
      "env": { "ORDERS_PG_PASSWORD": "${env:ORDERS_PG_PASSWORD}" }
    }
  }
}
```

## Any other client

The server speaks MCP over stdio (`incident-mcp serve`) and streamable HTTP at
`/mcp` with `Authorization: Bearer <token>` (`incident-mcp serve -http`). The
name and version the client sends when it connects end up in the `agent` field
of the audit log.

## What to tell the agent

The tool descriptions are written for the agent, so it needs no prompt to use
them. One line helps: "Start with incident_snapshot, then dig into what it
shows." The agent sees only what the tools return; it cannot run its own
queries, so when it asks for something no tool gives, that is the answer.
