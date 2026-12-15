# MongoDB

## The user

Create a user that can read and watch the server, once, before an incident:

```js
db.getSiblingDB("admin").createUser({
  user: "incident_ro",
  pwd: passwordPrompt(),
  roles: [
    "clusterMonitor",     // running operations, top, replication, server status
    "readAnyDatabase",    // collections and indexes; or "read" on the databases you need
  ],
})
```

```yaml
mongodb:
  - name: carts
    uri: mongodb://incident_ro:${CARTS_MONGO_PASSWORD}@db-1,db-2,db-3/?replicaSet=rs0&authSource=admin
```

A replica set, a sharded cluster through `mongos`, or a single server all work.
MongoDB 6.0, 7.0 and 8.0 are tested.

## What is checked at start

The server asks MongoDB what the user may do (`connectionStatus` with
`showPrivileges`) and refuses to start, with every reason, when the user:

- is not authenticated: without access control anyone can write;
- has an action that changes data or schema on any resource: `insert`, `update`,
  `remove`, `dropCollection`, `createIndex`, `collMod` and the like;
- can manage users or roles;
- can stop other people's work or change the running server: `killop`,
  `killAnySession`, `fsync`, `shutdown`, `setParameter`, replica set
  reconfiguration, sharding changes.

`root`, `dbOwner`, `readWrite`, `hostManager` and `clusterManager` are refused;
`clusterMonitor`, `read` and `readAnyDatabase` are not.

Without `clusterMonitor` the server still starts, and `sources` says which
tools are off and which action is missing.

The client then watches every command it sends. Only reads are allowed: `find`,
`aggregate` without `$out` or `$merge`, `explain` of those, `currentOp`, `top`,
`serverStatus`, `replSetGetStatus`, listings. If any other command is ever sent,
every later call to the deployment fails with its name, instead of carrying on.

Queries on your own collections: [named-queries.md](named-queries.md#mongodb).

## Tools

| Tool | Arguments | What it returns |
|---|---|---|
| `mongo_ops` | `min_seconds`, `limit` | operations running now and transactions left open, longest first: namespace, seconds, whether it waits for a lock, `plan_summary` (`COLLSCAN` reads the whole collection), the client, and the command with every value replaced by `?` |
| `mongo_top` | `window_seconds` (default 5, 0 for totals since start), `limit` | time and operations per collection between two `top` readings, reads and writes apart; `mongod` only, not `mongos` |
| `mongo_replication` | | each member's state, health, lag behind the primary, sync source and last heartbeat message, and how many hours the oplog holds |
| `mongo_indexes` | `database`, `collection` | each index with its key, options, size and how many operations used it since the server started, and the collection's size |

`incident_snapshot` shows the 10 longest operations and open transactions of 10
seconds or more, how many wait for a lock, and members more than 10 seconds
behind or unhealthy.

What to look for:

- An `idleSession` with a transaction: a request that started a transaction
  and did not finish it. Its writes hold locks until it commits, aborts or hits
  `transactionLifetimeLimitSeconds` (60 by default): writes to the same documents
  outside a transaction wait for it, and other transactions fail with
  `WriteConflict`.
- `COLLSCAN` on a large collection: a query without a usable index. The command
  shape shows which fields it searches; `mongo_indexes` shows what exists.
- A secondary whose lag grows towards `oplog_hours`: it will fall off the oplog
  and need a full resync.

Commands lose their values before they leave the server: a filter on an email
shows as `{"email": "?"}`. Driver monitoring and oplog reads by secondaries are
left out.
