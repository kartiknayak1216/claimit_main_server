const kafka = require("../config/kafka");
const { TOPICS } = require("../config/admin");

const producer = kafka.producer();
let connected = false;

async function connectProducer() {
  if (connected) return;
  await producer.connect();
  connected = true;
  console.log("[Producer] Connected");
}

async function publishResult(job, filingResult) {
  await connectProducer();

  const isSuccess = filingResult.success === true;
  const topic = isSuccess ? TOPICS.CLAIM_FILED : TOPICS.CLAIM_FAILED;

  const message = {
    jobId: job.jobId,
    userId: job.userId,
    settlementId: job.settlement._id,
    settlementName: job.settlement.name,
    estimatedPayout: job.settlement.estimatedPayout,
    filingDeadline: job.settlement.filingDeadline,
    status: isSuccess ? "success" : "failed",
    confirmationText: filingResult.confirmationText || null,
    confirmationNumber: filingResult.confirmationNumber || null,
    failureReason: filingResult.failureReason || null,
    failureDetail: filingResult.failureDetail || null,
    missingFields: filingResult.missingFields || [],
    formSnapshot: filingResult.formSnapshot || null,
    streamingUrl: filingResult.streamingUrl || null,
    attemptedAt: job.attemptedAt,
    resultAt: new Date().toISOString(),
  };

  await producer.send({
    topic,
    messages: [{ key: job.jobId, value: JSON.stringify(message) }],
  });

  console.log(`[Producer] → '${topic}': ${job.settlement.name} — ${message.status}`);
  return message;
}

async function publishFileClaim(job) {
  await connectProducer();
  await producer.send({
    topic: TOPICS.FILE_CLAIM,
    messages: [{ key: job.jobId, value: JSON.stringify(job) }],
  });
  console.log(`[Producer] → 'file-claim': ${job.settlement.name}`);
}

async function disconnectProducer() {
  await producer.disconnect();
  connected = false;
}

module.exports = { publishResult, publishFileClaim, disconnectProducer };
