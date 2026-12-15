// Create the activity_logs collection for variant M1, M2 or M3.
// Usage:
//   docker compose exec -e VARIANT=M2 mongo mongosh /setup/setup.js
//
// M3 (time-series) stores { service, entity_type } under `meta`, so the loader must
// reshape documents for M3. metaField is kept low-cardinality on purpose: a high-cardinality
// meta (e.g. entity_id) makes tiny buckets and defeats the time-series layout. Test that too if curious.

const variant = (process.env.VARIANT || 'M2').toUpperCase();
db = db.getSiblingDB('potato');
db.activity_logs.drop();

if (variant === 'M3') {
  db.createCollection('activity_logs', {
    timeseries: { timeField: 'time', metaField: 'meta', granularity: 'seconds' },
  });
  db.activity_logs.createIndex({ entity_id: 1, time: -1 });
  db.activity_logs.createIndex({ actor_id: 1, time: -1 });
  // meta + time index is created automatically for time-series collections
} else {
  db.createCollection('activity_logs');
  if (variant === 'M2') {
    db.activity_logs.createIndex({ entity_type: 1, entity_id: 1, time: -1 }); // Q1
    db.activity_logs.createIndex({ actor_id: 1, time: -1 });                  // Q2
    db.activity_logs.createIndex({ service: 1, time: -1 });                   // Q3
    db.activity_logs.createIndex({ time: -1 });                               // Q4, R1
    db.activity_logs.createIndex({ 'metadata.order_id': 1 }, { sparse: true }); // Q5
  }
  // M1: only the default _id index. This is the "grew organically" baseline.
}

print(`activity_logs ready for ${variant}`);
printjson(db.activity_logs.getIndexes());
