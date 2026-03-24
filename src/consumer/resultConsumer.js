const kafka = require("../config/kafka");
const { connectMongo } = require("../config/mongo");
const { TOPICS } = require("../config/admin");

const consumer = kafka.consumer({
  groupId: "claimit-filer-result-processor",
  sessionTimeout: 300000,
  heartbeatInterval: 10000,
});

async function startResultConsumer() {
  const db = await connectMongo();
  const filedClaims = db.collection("filed_claims");

  await consumer.connect();
  console.log("[ResultConsumer] Listening to claim-filed and claim-failed");

  await consumer.subscribe({
    topics: [TOPICS.CLAIM_FILED, TOPICS.CLAIM_FAILED],
    fromBeginning: false,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      let data;
      try { data = JSON.parse(message.value.toString()); }
      catch (err) { console.error("[ResultConsumer] Parse error:", err.message); return; }

      console.log(`[ResultConsumer] ${data.status} — ${data.settlementName}`);

      // Always upsert by jobId — guaranteed unique per attempt
      await filedClaims.updateOne(
        { jobId: data.jobId },
        {
          $set: {
            jobId: data.jobId,
            userId: data.userId,
            settlementId: data.settlementId,
            settlementName: data.settlementName,
            estimatedPayout: data.estimatedPayout,
            filingDeadline: data.filingDeadline,
            status: data.status,                        // "success" or "failed"
            confirmationText: data.confirmationText || null,
            confirmationNumber: data.confirmationNumber || null,
            failureReason: data.failureReason || null,
            failureDetail: data.failureDetail || null,
            missingFields: data.missingFields || [],
            formSnapshot: data.formSnapshot || null,
            streamingUrl: data.streamingUrl || null,
            attemptedAt: data.attemptedAt,
            resultAt: data.resultAt,
            updatedAt: new Date().toISOString(),
          },
        },
        { upsert: true }
      );

      if (data.status === "success") {
        console.log(`[ResultConsumer] ✅ ${data.settlementName}`);
        console.log(`  Confirmation: ${data.confirmationText || data.confirmationNumber}`);
        if (data.streamingUrl) console.log(`  Replay: ${data.streamingUrl}`);
      } else {
        console.log(`[ResultConsumer] ❌ ${data.settlementName}`);
        console.log(`  Reason: ${data.failureReason} — ${data.failureDetail}`);
        if (data.missingFields?.length > 0) {
          const fields = data.missingFields.map(f => typeof f === "string" ? f : `${f.fieldLabel}`);
          console.log(`  Missing: ${fields.join(", ")}`);
        }
      }
    },
  });
}

module.exports = { startResultConsumer };
