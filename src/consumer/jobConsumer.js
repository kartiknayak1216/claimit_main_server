const kafka = require("../config/kafka");
const { TOPICS } = require("../config/admin");
const { fileClaim } = require("../filer/tinyfish");
const { publishResult } = require("../filer/producer");
const { connectMongo } = require("../config/mongo");
const { getJobSSE } = require("../api/sse");

const consumer = kafka.consumer({
  groupId: "claimit-filer-job-processor",
  sessionTimeout: 300000,   // 5 min — TinyFish jobs take a while
  heartbeatInterval: 10000,
});

function pushToSSE(jobId, event) {
  const clients = getJobSSE(jobId);
  if (!clients || clients.size === 0) return;
  const payload = `data: ${JSON.stringify(event)}\n\n`;
  clients.forEach((client) => {
    try { client.write(payload); } catch {}
  });
}

async function startJobConsumer() {
  await consumer.connect();
  console.log("[JobConsumer] Listening to file-claim");
  await consumer.subscribe({ topic: TOPICS.FILE_CLAIM, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      let job;
      try { job = JSON.parse(message.value.toString()); }
      catch (err) { console.error("[JobConsumer] Parse error:", err.message); return; }

      console.log(`\n[JobConsumer] Job: ${job.jobId} — ${job.settlement?.name}`);

      if (!job.jobId || !job.userId || !job.settlement || !job.userProfile) {
        console.error("[JobConsumer] Invalid job — skipping"); return;
      }

      const db = await connectMongo();

      const onEvent = async (event) => {
        // Always push to SSE clients watching this job
        pushToSSE(job.jobId, event);

        // Save streaming URL to DB immediately the moment we have it
        if (event.type === "STREAMING_URL" && event.streaming_url) {
          await db.collection("filed_claims").updateOne(
            { jobId: job.jobId },
            { $set: { streamingUrl: event.streaming_url, updatedAt: new Date().toISOString() } }
          );
          console.log(`[JobConsumer] ✓ Streaming URL saved to DB`);
        }

        // Update status to running once agent starts
        if (event.type === "STARTED") {
          await db.collection("filed_claims").updateOne(
            { jobId: job.jobId },
            { $set: { status: "running", runId: event.run_id, updatedAt: new Date().toISOString() } }
          );
        }
      };

      let filingResult;
      try {
        filingResult = await fileClaim(job, onEvent);
      } catch (err) {
        console.error("[JobConsumer] Error:", err.message);
        filingResult = {
          success: false,
          failureReason: "FORM_ERROR",
          failureDetail: `Agent error: ${err.message}`,
          missingFields: [],
          formSnapshot: null,
          confirmationText: null,
          confirmationNumber: null,
          streamingUrl: null,
        };
      }

      // Tell SSE clients the job is done
      pushToSSE(job.jobId, { type: "JOB_DONE", success: filingResult.success });

      // Close all SSE connections for this job
      const clients = getJobSSE(job.jobId);
      if (clients?.size > 0) {
        clients.forEach((client) => { try { client.end(); } catch {} });
      }

      await publishResult(job, filingResult);
      console.log(`[JobConsumer] Done: ${job.jobId}\n`);
    },
  });
}

module.exports = { startJobConsumer };
