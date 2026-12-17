// Initialises the single-node replica set rs0, creates the indexes from
// architecture/contracts/mongodb-collections.md (that file is the source of truth: change it first) and loads
// the bootstrap model written by gametrend.ml.bootstrap (architecture/ml/README.md#training-runs).
// Run by mongo-init with mongosh. Safe to run again: an existing replica set and identical indexes are kept;
// an existing index with other options than below fails the run (IndexOptionsConflict), on purpose.

const COEFFS_FIELDS = ["model", "platform", "source", "trained_at", "coeffs", "preprocessing", "train_from", "train_to"];
const HEALTH_FIELDS = ["platform", "source", "evaluated_at", "mae_model", "mae_now", "mae_yesterday", "n"];

function checkDocs(docs, name, fields) {
  if (!Array.isArray(docs)) throw new Error("bootstrap file: " + name + " is not an array");
  docs.forEach((d, i) => {
    const missing = fields.filter((f) => d === null || typeof d !== "object" || !(f in d));
    if (missing.length) throw new Error("bootstrap file: " + name + "[" + i + "] misses " + missing.join(", "));
    if (d.source !== "bootstrap") throw new Error("bootstrap file: " + name + "[" + i + "] has source " + d.source);
  });
}

// A missing file is logged and skipped (no bootstrap model yet: speed computes no trend score and no
// projection). A file that does not parse or misses fields fails the run. The bootstrap documents in the
// database are replaced by the file's, in one transaction; `retrain` documents are not touched.
function loadBootstrap(g, path) {
  const fs = require("fs");
  if (!fs.existsSync(path)) {
    print("no " + path + ": bootstrap model not loaded");
    return;
  }
  // canonical Extended JSON, relaxed: false keeps Int32 / Double / Date
  const doc = EJSON.parse(fs.readFileSync(path, "utf8"), { relaxed: false });
  if (doc === null || typeof doc !== "object") throw new Error("bootstrap file: not an object");
  checkDocs(doc.model_coeffs, "model_coeffs", COEFFS_FIELDS);
  checkDocs(doc.model_health, "model_health", HEALTH_FIELDS);

  const session = db.getMongo().startSession();
  const s = session.getDatabase("gametrend");
  session.startTransaction();
  try {
    s.model_coeffs.deleteMany({ source: "bootstrap" });
    s.model_health.deleteMany({ source: "bootstrap" });
    if (doc.model_coeffs.length) s.model_coeffs.insertMany(doc.model_coeffs);
    if (doc.model_health.length) s.model_health.insertMany(doc.model_health);
    session.commitTransaction();
  } catch (e) {
    session.abortTransaction();
    throw e;
  } finally {
    session.endSession();
  }
  print("bootstrap model loaded: " + doc.model_coeffs.length + " model_coeffs, " + doc.model_health.length + " model_health");
}

try {
  let initiated = true;
  try {
    rs.status();
  } catch (e) {
    if (e.codeName !== "NotYetInitialized") throw e;
    initiated = false;
  }
  if (!initiated) {
    print("initiating replica set rs0");
    // Host as other containers reach it; from this computer use directConnection=true (see .env.example).
    rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongodb:27017" }] });
  }

  const deadline = Date.now() + 60 * 1000;
  while (!db.hello().isWritablePrimary) {
    if (Date.now() > deadline) throw new Error("no PRIMARY after 60 s");
    sleep(1000);
  }
  print("replica set rs0 is PRIMARY");

  const g = db.getSiblingDB("gametrend");

  g.game_metrics.createIndex({ platform: 1, id: 1, ts: 1 }, { unique: true });
  g.game_metrics.createIndex({ platform: 1, ts: -1 });

  g.game_metrics_hourly.createIndex({ platform: 1, id: 1, hour_ts: 1 }, { unique: true });

  g.games.createIndex({ platform: 1, id: 1 }, { unique: true });
  g.games.createIndex({ platform: 1, genre_l1: 1 });

  g.tracked_games.createIndex({ platform: 1, id: 1 }, { unique: true });

  g.bv_matches.createIndex({ steam_id: 1, roblox_id: 1 }, { unique: true });
  g.bv_matches.createIndex({ roblox_id: 1 });

  // Keys before `source` was added: a bootstrap and a retrained model with the same trained_at would collide.
  // Dropped by name on volumes created before, then the contract's keys are created.
  const oldIndexes = { model_coeffs: "model_1_platform_1_trained_at_-1", model_health: "platform_1_evaluated_at_-1" };
  Object.keys(oldIndexes).forEach((c) => {
    if (!g.getCollectionNames().includes(c)) return;
    if (g[c].getIndexes().some((i) => i.name === oldIndexes[c])) {
      print("dropping old index " + c + "." + oldIndexes[c]);
      g[c].dropIndex(oldIndexes[c]);
    }
  });
  g.model_coeffs.createIndex({ model: 1, platform: 1, source: 1, trained_at: -1 }, { unique: true });

  g.model_health.createIndex({ platform: 1, source: 1, evaluated_at: -1 }, { unique: true });

  g.ingest_stats.createIndex({ feed: 1, ts: 1 }, { unique: true });

  loadBootstrap(g, "/models/bootstrap.json");

  g.getCollectionNames().sort().forEach((c) => {
    print(c + ": " + g[c].getIndexes().map((i) => i.name).join(", "));
  });
} catch (e) {
  print("ERROR: " + e);
  quit(1);
}
