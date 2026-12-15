// The shop database of the lab: one event per thing that happens to an order.
// Runs once, as root, when the volume is empty.
const shop = db.getSiblingDB("shop");
shop.createCollection("order_events");
// Events are read by order. There is no index on psp_ref: the mongo-scan
// scenario looks events up by it.
shop.order_events.createIndex({ order_id: 1, at: 1 });

// An order_created event for each of the 300k orders in PostgreSQL, so that a
// collection scan takes long enough to see.
const start = new Date(Date.now() - 30 * 24 * 3600 * 1000);
for (let from = 1; from <= 300000; from += 10000) {
  const batch = [];
  for (let id = from; id < from + 10000; id++) {
    batch.push({ order_id: NumberLong(id), type: "order_created", amount_cents: NumberLong(100 + (id % 50000)), at: new Date(start.getTime() + id * 1000) });
  }
  shop.order_events.insertMany(batch, { ordered: false });
}

// The service's own user.
shop.createUser({ user: "orders", pwd: "orders", roles: [{ role: "readWrite", db: "shop" }] });

// incident-mcp's user, as docs/mongodb.md says: reads every database and the
// server's state, writes nothing.
db.getSiblingDB("admin").createUser({ user: "incident_ro", pwd: "incident_ro", roles: ["readAnyDatabase", "clusterMonitor"] });
