const express = require("express");
const cors = require("cors");

const authRoutes = require("./routes/auth");
const profileRoutes = require("./routes/profile");
const itemsRoutes = require("./routes/items");
const claimsRoutes = require("./routes/claims");
const settlementsRoutes = require("./routes/settlements");
const matchesRoutes = require("./routes/matches");

function createServer() {
  const app = express();

  app.use(cors());
  app.use(express.json());

  // Health check
  app.get("/health", (_, res) => res.json({ status: "ok", service: "claimit-filer-api" }));

  // Routes
  app.use("/api/auth", authRoutes);
  app.use("/api/profile", profileRoutes);
  app.use("/api/items", itemsRoutes);
  app.use("/api/claims", claimsRoutes);
  app.use("/api/settlements", settlementsRoutes);
  app.use("/api/matches", matchesRoutes);

  // 404
  app.use((req, res) => res.status(404).json({ error: `Route ${req.method} ${req.path} not found` }));

  // Global error handler
  app.use((err, req, res, next) => {
    console.error("[API Error]", err.message);
    res.status(500).json({ error: err.message });
  });

  return app;
}

module.exports = { createServer };
