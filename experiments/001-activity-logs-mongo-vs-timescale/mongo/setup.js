// Create the inventory_events collection for variant M1, M2 or M3.
// Usage:
//   docker compose exec -e VARIANT=M2 mongo mongosh /setup/setup.js
//
// Documents use MongoDB's natural nested shape (the loader builds it from the flat NDJSON):
//   { created_at, store_id, item_id, sku_id, actor_id, channel, reason,
//     ref:   { type, id },
//     stock: { delta, after },
//     price: { cents, delta_cents, cost_cents, cost_delta_cents },
//     attributes: { ... }, event_id: UUID(...) }
// event_id is a binary UUID (16 bytes), like Postgres' uuid type, so storage stays comparable.
//
// M3 (time-series) puts store_id under `meta`, the field Mongo groups buckets by.

const variant = (process.env.VARIANT || 'M2').toUpperCase();
db = db.getSiblingDB('potato');
db.inventory_events.drop();

if (variant === 'M3') {
  db.createCollection('inventory_events', {
    timeseries: { timeField: 'created_at', metaField: 'meta', granularity: 'seconds' },
  });
  db.inventory_events.createIndex({ 'meta.store_id': 1, item_id: 1, created_at: -1 });
  db.inventory_events.createIndex({ 'meta.store_id': 1, sku_id: 1, created_at: -1 });
  db.inventory_events.createIndex({ 'meta.store_id': 1, actor_id: 1, created_at: -1 });
  db.inventory_events.createIndex({ 'meta.store_id': 1, 'ref.type': 1, 'ref.id': 1 });
  db.inventory_events.createIndex({ reason: 1, created_at: -1 });
  // meta + created_at index is created automatically for time-series collections
} else {
  db.createCollection('inventory_events');
  if (variant === 'M2') {
    db.inventory_events.createIndex({ store_id: 1, item_id: 1, created_at: -1 });    // Q1
    db.inventory_events.createIndex({ store_id: 1, sku_id: 1, created_at: -1 });     // Q2
    db.inventory_events.createIndex({ store_id: 1, actor_id: 1, created_at: -1 });   // Q3
    db.inventory_events.createIndex({ store_id: 1, 'ref.type': 1, 'ref.id': 1 });    // Q4
    db.inventory_events.createIndex({ store_id: 1, created_at: -1 });                // Q5, Q7
    db.inventory_events.createIndex({ reason: 1, created_at: -1 });                  // Q6
  }
  // M1: only the default _id index. This is the "grew organically" baseline.
}

print(`inventory_events ready for ${variant}`);
printjson(db.inventory_events.getIndexes());
