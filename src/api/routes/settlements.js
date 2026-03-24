const { Router } = require("express");
const { connectMongo } = require("../../config/mongo");

const router = Router();

// GET /api/settlements
// Returns all open settlements from the DB (scraped by scraper-service)
router.get("/", async (req, res) => {
  try {
    const db = await connectMongo();
    const settlements = await db
      .collection("settlements")
      .find({})
      .sort({ createdAt: -1 })
      .toArray();

    res.json({ success: true, settlements, total: settlements.length });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GET /api/settlements/:id
// Get single settlement detail
router.get("/:id", async (req, res) => {
  try {
    const { ObjectId } = require("mongodb");
    const db = await connectMongo();
    const settlement = await db
      .collection("settlements")
      .findOne({ _id: new ObjectId(req.params.id) });

    if (!settlement) return res.status(404).json({ error: "Settlement not found" });
    res.json({ success: true, settlement });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
