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
