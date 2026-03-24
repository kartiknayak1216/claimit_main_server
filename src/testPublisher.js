// testPublisher.js — run this manually to push a test job into the pipeline
// Usage: node src/testPublisher.js
//
// This simulates what will eventually come from the User Service
// when a user approves a claim match

const dns = require("dns");
dns.setServers(["8.8.8.8", "8.8.4.4"]);
dns.setDefaultResultOrder("ipv4first");

require("dotenv").config();
const { v4: uuidv4 } = require("uuid");
const kafka = require("./config/kafka");
const { TOPICS } = require("./config/admin");

// ── Test data — use a real settlement from your MongoDB ──────────────────────
const testJob = {
  jobId: uuidv4(),
  userId: "test-user-001",

  userProfile: {
    firstName: "Kartik",
    lastName: "Nayak",
    email: "kartik@example.com",
    phone: "9999999999",
    address: "123 Main Street",
    city: "Mumbai",
    state: "MH",
    zip: "400001",
    dateOfBirth: "1999-01-15",
    // Add any extra fields the user provides — TinyFish will use whatever is here
    // classMemberId: "CM-12345",
    // lastFourSSN: "1234",
    // purchaseYear: "2024",
  },

  // Use Ideal Image settlement — proofRequired: false, low payout, good for testing
  settlement: {
    _id: "69b571f5e9caa3a6772aa9ba",
    name: "$3.5M Ideal Image web tracking class action settlement",
    claimFormUrl: "https://forms.ksacms.com/efiling/fr/eform/IDEALIMAGESETTLEMENT_claimform/new?form-version=1&fr-wizard-page=section-1",
    proofRequired: false,
    estimatedPayout: "$17",
    filingDeadline: "2026-04-27",
  },

  attemptedAt: new Date().toISOString(),
};

async function publishTestJob() {
  const producer = kafka.producer();
  await producer.connect();

  await producer.send({
    topic: TOPICS.FILE_CLAIM,
    messages: [
      {
        key: testJob.jobId,
        value: JSON.stringify(testJob),
      },
    ],
  });

  console.log("✅ Test job published to file-claim topic");
  console.log("   Job ID:", testJob.jobId);
  console.log("   Settlement:", testJob.settlement.name);
  console.log("\nNow check the filer service console — it should pick up the job and start filing.");

  await producer.disconnect();
}

publishTestJob().catch((err) => {
  console.error("❌ Failed to publish test job:", err.message);
  process.exit(1);
});
