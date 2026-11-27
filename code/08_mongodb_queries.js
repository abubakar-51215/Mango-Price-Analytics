// Stage 5 (Part 2): 3 Meaningful MongoDB Aggregation Queries (bigdata_project)
db = db.getSiblingDB("bigdata_project");

print("=================================================================");
print("Big Data Project - Stage 5(b): MongoDB 3 Analytical Queries");
print("=================================================================");

print("\n--- [MongoDB Query 1] Top 10 Highest Priced Mandi-Variety Pairs (min 20 obs) ---");
const q1High = db.mango_prices.aggregate([
  { $group: {
      _id: { variety: "$commodity.variety", market: "$location.market" },
      observations: { $sum: 1 },
      avg_fqp_kg: { $avg: "$prices.fqp_kg" },
      max_kg: { $max: "$prices.max_kg" }
  }},
  { $match: { observations: { $gte: 20 } } },
  { $sort: { avg_fqp_kg: -1 } },
  { $limit: 10 },
  { $project: { _id: 0, variety: "$_id.variety", market: "$_id.market", observations: 1, avg_fqp_kg: { $round: ["$avg_fqp_kg", 2] }, max_kg: { $round: ["$max_kg", 2] } } }
]).toArray();
printjson(q1High);

print("\n--- [MongoDB Query 2] Variety-Wise Wholesale Average Price & Spread Across Punjab ---");
const q2Var = db.mango_prices.aggregate([
  { $group: {
      _id: "$commodity.variety",
      observations: { $sum: 1 },
      avg_fqp_kg: { $avg: "$prices.fqp_kg" },
      min_kg: { $min: "$prices.min_kg" },
      max_kg: { $max: "$prices.max_kg" },
      avg_spread_pct: { $avg: "$prices.spread_pct" }
  }},
  { $sort: { avg_fqp_kg: -1 } },
  { $project: { _id: 0, variety: "$_id", observations: 1, avg_fqp_kg: { $round: ["$avg_fqp_kg", 2] }, min_kg: { $round: ["$min_kg", 2] }, max_kg: { $round: ["$max_kg", 2] }, avg_spread_pct: { $round: ["$avg_spread_pct", 2] } } }
]).toArray();
printjson(q2Var);

print("\n--- [MongoDB Query 3] Multan Benchmark vs Major Punjab Mandis by Year ---");
const q3Multan = db.mango_prices.aggregate([
  { $match: { "location.market": { $in: ["Multan", "Lahore", "Faisalabad", "Rawalpindi", "Bahawalpur", "Rahim Yar Khan", "Sargodha"] } } },
  { $group: {
      _id: { market: "$location.market", year: "$temporal.year" },
      observations: { $sum: 1 },
      avg_fqp_kg: { $avg: "$prices.fqp_kg" }
  }},
  { $sort: { "_id.year": -1, avg_fqp_kg: -1 } },
  { $limit: 21 },
  { $project: { _id: 0, market: "$_id.market", year: "$_id.year", observations: 1, avg_fqp_kg: { $round: ["$avg_fqp_kg", 2] } } }
]).toArray();
printjson(q3Multan);

print("\n__MONGO_JSON_START__");
print(JSON.stringify({ q1_top_market_varieties: q1High, q2_variety_summary: q2Var, q3_multan_vs_major_mandis: q3Multan }));
print("__MONGO_JSON_END__");
