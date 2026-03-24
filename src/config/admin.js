const kafka = require("./kafka");
const { connectMongo } = require("./mongo");

const TOPICS = {
  FILE_CLAIM: "file-claim",
  CLAIM_FILED: "claim-filed",
  CLAIM_FAILED: "claim-failed",
};

async function createTopics() {
  const admin = kafka.admin();
  await admin.connect();
  const existing = await admin.listTopics();
  const toCreate = Object.values(TOPICS)
    .filter((t) => !existing.includes(t))
    .map((t) => ({ topic: t, numPartitions: 3 }));

  if (toCreate.length > 0) {
    await admin.createTopics({ topics: toCreate });
    toCreate.forEach((t) => console.log(`✅ Topic '${t.topic}' created`));
  } else {
    console.log("[Admin] Kafka: all topics exist");
  }
  await admin.disconnect();
}

async function createIndexes() {
  const db = await connectMongo();

  // filed_claims
  const filedClaims = db.collection("filed_claims");
  await filedClaims.createIndex({ jobId: 1 }, { unique: true });
  await filedClaims.createIndex({ userId: 1 });
  await filedClaims.createIndex({ settlementId: 1 });
  await filedClaims.createIndex({ status: 1 });
  await filedClaims.createIndex({ userId: 1, settlementId: 1 });

  // users
  const users = db.collection("users");
  await users.createIndex({ email: 1 }, { unique: true });

  // user_items (purchases)
  const items = db.collection("user_items");
  await items.createIndex({ userId: 1 });

  console.log("[Admin] MongoDB: all indexes ready");
}

async function bootstrap() {
  console.log("[Admin] Bootstrapping...");
  await createTopics();
  await createIndexes();
  console.log("[Admin] Bootstrap complete ✅");
}

module.exports = { bootstrap, TOPICS };
