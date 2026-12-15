// Indexes for M2 and M3, created AFTER the bulk load. Same logical indexes as postgres/indexes.sql.
// M1 deliberately gets none: only the default _id index ("it grew organically").
//   docker compose exec -e VARIANT=M2 mongo mongosh --quiet /setup/indexes.js

const variant = (process.env.VARIANT || 'M2').toUpperCase();
db = db.getSiblingDB('potato');
const store = variant === 'M3' ? 'meta.store_id' : 'store_id';

if (variant === 'M1') {
  print('M1: no extra indexes');
} else {
  db.inventory_events.createIndexes([
    { [store]: 1, item_id: 1, created_at: -1 },        // Q1 item history
    { [store]: 1, sku_id: 1, created_at: -1 },         // Q2 SKU history
    { [store]: 1, actor_id: 1, created_at: -1 },       // Q3 staff activity
    { [store]: 1, 'ref.type': 1, 'ref.id': 1 },        // Q4 reference lookup
    { [store]: 1, created_at: -1 },                    // Q5 export, Q7
    { reason: 1, created_at: -1 },                     // Q6 ops report
  ]);
  print(`${variant}: ${db.inventory_events.getIndexes().length} indexes`);
}
