// Switch to (or create) traffic_analytics database
use traffic_analytics;

// Create predictions collection with schema validation
db.createCollection("predictions", {
    validator: {
        $jsonSchema: {
            bsonType: "object",
            required: ["location_id", "timestamp", "vehicle_count", "avg_speed", "congestion_label"],
            properties: {
                location_id:       { bsonType: "string" },
                timestamp:         { bsonType: "string" },
                vehicle_count:     { bsonType: "int" },
                avg_speed:         { bsonType: "double" },
                temperature:       { bsonType: "double" },
                rain_mm:           { bsonType: "double" },
                congestion_label:  { bsonType: "string" },
                prediction:        { bsonType: "int" }
            }
        }
    }
});

// Create compound index for fast dashboard queries
db.predictions.createIndex(
    { location_id: 1, timestamp: -1 },
    { name: "location_time_idx" }
);

// Create index for time-series queries
db.predictions.createIndex(
    { timestamp: -1 },
    { name: "time_idx" }
);

print("✅ MongoDB setup complete!");
print("   Database  : traffic_analytics");
print("   Collection: predictions");
print("   Indexes   : location_time_idx, time_idx");
