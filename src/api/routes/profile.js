const { Router } = require("express");
const { connectMongo } = require("../../config/mongo");
const { ObjectId } = require("mongodb");

const router = Router();

// GET /api/profile/:userId
router.get("/:userId", async (req, res) => {
  try {
    const db = await connectMongo();
    const user = await db.collection("users").findOne({
      _id: new ObjectId(req.params.userId),
    });
    if (!user) return res.status(404).json({ error: "User not found" });
    res.json({ success: true, profile: user.profile || {}, user });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/profile/:userId
// User can send ANY fields — we merge them all into profile
// This is how they add extra data like classMemberId, dateOfBirth, SSN etc
router.post("/:userId", async (req, res) => {
  try {
    const db = await connectMongo();
    const updates = req.body;

    if (!updates || Object.keys(updates).length === 0) {
      return res.status(400).json({ error: "No profile data provided" });
    }

    // Build $set for each field under profile.*
    const profileSet = {};
    Object.entries(updates).forEach(([key, value]) => {
      profileSet[`profile.${key}`] = value;
    });

    const result = await db.collection("users").findOneAndUpdate(
      { _id: new ObjectId(req.params.userId) },
      { $set: { ...profileSet, updatedAt: new Date().toISOString() } },
      { returnDocument: "after" }
    );

    if (!result) return res.status(404).json({ error: "User not found" });

    console.log(`[Profile] Updated for user ${req.params.userId}:`, Object.keys(updates));
    res.json({ success: true, profile: result.profile });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
