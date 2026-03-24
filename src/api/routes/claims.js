const { Router } = require("express");
const { connectMongo } = require("../../config/mongo");
const { publishFileClaim } = require("../../filer/producer");
const { registerSSE, unregisterSSE } = require("../sse");
const { v4: uuidv4 } = require("uuid");
const { ObjectId } = require("mongodb");

const router = Router();

// IMPORTANT: specific routes MUST come before /:userId
// Express matches top-to-bottom — /live/:id and /job/:id must be before /:userId

// ─── OPTIONS preflight for SSE (CORS) ────────────────────────────────────────
router.options("/live/:jobId", (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET");
  res.setHeader("Access-Control-Allow-Headers", "*");
  res.sendStatus(204);
});

// ─── GET /api/claims/live/:jobId — SSE stream ─────────────────────────────────
router.get("/live/:jobId", async (req, res) => {
  const { jobId } = req.params;

  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.flushHeaders();

  // Send current DB state immediately so frontend has latest info
  try {
    const db = await connectMongo();
    const claim = await db.collection("filed_claims").findOne({ jobId });
    if (claim) {
      res.write(`data: ${JSON.stringify({ type: "CURRENT_STATE", claim })}\n\n`);
      if (claim.streamingUrl) {
        res.write(`data: ${JSON.stringify({ type: "STREAMING_URL", streaming_url: claim.streamingUrl })}\n\n`);
      }
      if (["success", "failed"].includes(claim.status)) {
        res.write(`data: ${JSON.stringify({ type: "JOB_DONE", success: claim.status === "success" })}\n\n`);
        res.end();
        return;
      }
    }
  } catch {}

  registerSSE(jobId, res);

  // Heartbeat every 20s to keep alive through proxies
  const heartbeat = setInterval(() => {
    try { res.write(`data: ${JSON.stringify({ type: "HEARTBEAT" })}\n\n`); } catch {}
  }, 20000);

  req.on("close", () => {
    clearInterval(heartbeat);
    unregisterSSE(jobId, res);
    console.log(`[SSE] Client disconnected from job ${jobId}`);
  });
});

// ─── GET /api/claims/job/:jobId — poll single job status ─────────────────────
router.get("/job/:jobId", async (req, res) => {
  try {
    const db = await connectMongo();
    const claim = await db.collection("filed_claims").findOne({ jobId: req.params.jobId });
    if (!claim) return res.status(404).json({ error: "Job not found" });
    res.json({ success: true, claim });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ─── POST /api/claims/apply ───────────────────────────────────────────────────
router.post("/apply", async (req, res) => {
  try {
    const { userId, settlement } = req.body;
    if (!userId) return res.status(400).json({ error: "userId required" });
    if (!settlement?.claimFormUrl) return res.status(400).json({ error: "settlement.claimFormUrl required" });

    const db = await connectMongo();
    const user = await db.collection("users").findOne({ _id: new ObjectId(userId) });
    if (!user) return res.status(404).json({ error: "User not found" });

    const userProfile = user.profile || {};
    if (Object.keys(userProfile).length === 0) {
      return res.status(400).json({
        error: "Profile is empty. Add your details before filing.",
        hint: "POST /api/profile/:userId",
      });
    }

    // Prevent re-filing a successful claim
    const alreadyFiled = await db.collection("filed_claims").findOne({
      userId,
      settlementId: settlement._id?.toString(),
      status: "success",
    });
    if (alreadyFiled) {
      return res.status(409).json({ error: "Already filed successfully", claim: alreadyFiled });
    }

    const jobId = uuidv4();
    const job = {
      jobId,
      userId,
      userProfile,
      settlement: {
        _id: settlement._id?.toString(),
        name: settlement.name,
        claimFormUrl: settlement.claimFormUrl,
        proofRequired: settlement.proofRequired || false,
        estimatedPayout: settlement.estimatedPayout || null,
        filingDeadline: settlement.filingDeadline || null,
      },
      attemptedAt: new Date().toISOString(),
    };

    // Save as pending immediately
    await db.collection("filed_claims").updateOne(
      { jobId },
      {
        $set: {
          jobId,
          userId,
          settlementId: job.settlement._id,
          settlementName: job.settlement.name,
          estimatedPayout: job.settlement.estimatedPayout,
          filingDeadline: job.settlement.filingDeadline,
          status: "pending",
          streamingUrl: null,
          runId: null,
          confirmationText: null,
          confirmationNumber: null,
          failureReason: null,
          failureDetail: null,
          missingFields: [],
          formSnapshot: null,
          attemptedAt: job.attemptedAt,
          updatedAt: new Date().toISOString(),
        },
      },
      { upsert: true }
    );

    await publishFileClaim(job);
    console.log(`[Claims] Queued: ${jobId} — ${settlement.name}`);

    res.json({
      success: true,
      jobId,
      settlementName: settlement.name,
      status: "pending",
      message: "Claim queued. Connect to liveUrl for real-time progress.",
    });
  } catch (err) {
    console.error("[Claims] Error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// ─── POST /api/claims/job/:jobId/inject — save missing fields ────────────────
router.post("/job/:jobId/inject", async (req, res) => {
  try {
    const { fields, userId } = req.body;
    if (!fields || Object.keys(fields).length === 0) {
      return res.status(400).json({ error: "fields object required" });
    }
    const db = await connectMongo();
    const profileSet = {};
    Object.entries(fields).forEach(([k, v]) => { profileSet[`profile.${k}`] = v; });
    await db.collection("users").updateOne(
      { _id: new ObjectId(userId) },
      { $set: { ...profileSet, updatedAt: new Date().toISOString() } }
    );
    res.json({ success: true, savedFields: Object.keys(fields) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /api/claims/:userId — all claims for user ───────────────────────────
router.get("/:userId", async (req, res) => {
  try {
    const db = await connectMongo();
    const claims = await db
      .collection("filed_claims")
      .find({ userId: req.params.userId })
      .sort({ updatedAt: -1 })
      .toArray();
    const byStatus = (s) => claims.filter(c => c.status === s).length;
    res.json({
      success: true,
      claims,
      summary: {
        total: claims.length,
        success: byStatus("success"),
        failed: byStatus("failed"),
        pending: byStatus("pending"),
        running: byStatus("running"),
      },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
