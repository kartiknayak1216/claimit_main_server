// DNS fix — must be first line before any other require
const dns = require("dns");
dns.setServers(["8.8.8.8", "8.8.4.4"]);
dns.setDefaultResultOrder("ipv4first");

require("dotenv").config();

const { bootstrap } = require("./config/admin");
const { startJobConsumer } = require("./consumer/jobConsumer");
const { startResultConsumer } = require("./consumer/resultConsumer");
const { createServer } = require("./api/server");

const PORT = process.env.PORT || 4000;

async function main() {
  console.log("[Main] ClaimIt Filer Service starting...");

  // 1 — Kafka topics + MongoDB indexes
  await bootstrap();

  // 2 — Kafka consumers
  await startJobConsumer();
  await startResultConsumer();

  // 3 — Express API
  const app = createServer();
  app.listen(PORT, () => {
    console.log(`[Main] API running on http://localhost:${PORT}`);
    console.log(`[Main] Endpoints:`);
    console.log(`        POST /api/auth/login`);
    console.log(`        GET  /api/profile/:userId`);
    console.log(`        POST /api/profile/:userId`);
    console.log(`        GET  /api/items/:userId`);
    console.log(`        GET  /api/settlements`);
    console.log(`        GET  /api/claims/:userId`);
    console.log(`        POST /api/claims/apply`);
  });

  console.log("[Main] Filer Service ready ✅");
}

main().catch((err) => {
  console.error("[Main] Fatal error:", err);
  process.exit(1);
});
