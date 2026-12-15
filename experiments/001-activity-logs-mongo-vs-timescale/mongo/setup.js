// Create an empty inventory_events collection for variant M1, M2 or M3.
//   docker compose exec -e VARIANT=M2 mongo mongosh --quiet /setup/setup.js
// Indexes are created after the bulk load, by indexes.js.
//
// Documents use MongoDB's natural nested shape (loaders/convert.py builds it from the NDJSON):
//   { created_at, store_id, item_id, sku_id, actor_id, channel, reason,
//     ref:   { type, id },
//     stock: { delta, after },
//     price: { cents, delta_cents, cost_cents, cost_delta_cents },
//     attributes: { ... }, event_id: UUID(...) }
// Empty fields are left out of the document rather than stored as null.
// event_id is a binary UUID (16 bytes), like Postgres' uuid type, so storage stays comparable.
//
// M3 (time-series) puts store_id under `meta`, the field Mongo groups its buckets by.

const variant = (process.env.VARIANT || 'M2').toUpperCase();
db = db.getSiblingDB('potato');
db.inventory_events.drop();

if (variant === 'M3') {
  db.createCollection('inventory_events', {
    timeseries: { timeField: 'created_at', metaField: 'meta', granularity: 'seconds' },
  });
} else {
  db.createCollection('inventory_events');
}
print(`inventory_events created for ${variant}`);
