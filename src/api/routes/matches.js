const { Router } = require("express");
const { connectMongo } = require("../../config/mongo");

const router = Router();

// Simple keyword matching — checks if any product/brand from settlement
// appears in any of the user's purchase items
function matchScore(item, settlement) {
  const itemText = `${item.productName} ${item.brand}`.toLowerCase();

  for (const product of settlement.products || []) {
    const words = product.toLowerCase().split(/\s+/).filter((w) => w.length > 3);
    if (words.some((w) => itemText.includes(w))) return { matched: true, matchedProduct: product };
  }

  for (const brand of settlement.brands || []) {
    if (itemText.includes(brand.toLowerCase())) return { matched: true, matchedProduct: brand };
  }

  return { matched: false };
}

function withinDateRange(purchaseDate, start, end) {
  if (!start && !end) return true; // no date restriction — qualifies
  const d = new Date(purchaseDate);
  if (isNaN(d)) return true;
  if (start && d < new Date(start)) return false;
  if (end && d > new Date(end)) return false;
  return true;
}

// GET /api/matches/:userId
// Cross-references user items against all settlements — returns qualifying matches
router.get("/:userId", async (req, res) => {
  try {
    const db = await connectMongo();

    const [items, settlements, filedClaims] = await Promise.all([
      db.collection("user_items").find({ userId: req.params.userId }).toArray(),
      db.collection("settlements").find({}).toArray(),
      db.collection("filed_claims").find({ userId: req.params.userId }).toArray(),
    ]);

    if (items.length === 0) {
      return res.json({
        success: true,
        matches: [],
        message: "No items found. Connect Amazon first.",
      });
    }

    const filedIds = new Set(filedClaims.map((c) => c.settlementId));

    const matches = [];

    for (const settlement of settlements) {
      for (const item of items) {
        const { matched, matchedProduct } = matchScore(item, settlement);
        if (!matched) continue;

        if (!withinDateRange(item.purchaseDate, settlement.purchaseDateStart, settlement.purchaseDateEnd)) continue;

        const existingClaim = filedClaims.find((c) => c.settlementId === settlement._id.toString());

        matches.push({
          settlementId: settlement._id,
          settlementName: settlement.name,
          estimatedPayout: settlement.estimatedPayout,
          filingDeadline: settlement.filingDeadline,
          proofRequired: settlement.proofRequired,
          claimFormUrl: settlement.claimFormUrl,
          matchedItem: item.productName,
          matchedOn: matchedProduct,
          claimStatus: existingClaim?.status || null, // null = not filed yet
          claimId: existingClaim?._id || null,
        });

        break; // one match per settlement is enough
      }
    }

    // Sort: not filed first, then by payout desc
    matches.sort((a, b) => {
      if (!a.claimStatus && b.claimStatus) return -1;
      if (a.claimStatus && !b.claimStatus) return 1;
      return 0;
    });

    res.json({ success: true, matches, total: matches.length });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
