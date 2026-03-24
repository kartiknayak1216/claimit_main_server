const { Router } = require("express");
const { connectMongo } = require("../../config/mongo");
const { v4: uuidv4 } = require("uuid");

const router = Router();

// Realistic fake Amazon purchase history
const FAKE_AMAZON_ITEMS = [
  { productName: "Joint Juice Glucosamine Supplement 30ct", brand: "Joint Juice", purchaseDate: "2021-06-15", price: "$24.99", retailer: "Amazon" },
  { productName: "Joint Juice Ready-to-Drink Beverage Cherry", brand: "Joint Juice", purchaseDate: "2020-03-22", price: "$18.99", retailer: "Amazon" },
  { productName: "Samsung Galaxy S21 5G 128GB", brand: "Samsung", purchaseDate: "2021-03-10", price: "$799.99", retailer: "Amazon" },
  { productName: "Red Bull Energy Drink 24pk 8.4oz", brand: "Red Bull", purchaseDate: "2022-08-20", price: "$39.99", retailer: "Amazon" },
  { productName: "Bose QuietComfort 35 Wireless Headphones", brand: "Bose", purchaseDate: "2020-11-28", price: "$299.99", retailer: "Amazon" },
  { productName: "Apple iPhone 7 64GB Space Gray", brand: "Apple", purchaseDate: "2019-09-14", price: "$649.99", retailer: "Amazon" },
  { productName: "Norton 360 Antivirus 1 Year Subscription", brand: "Norton", purchaseDate: "2022-01-05", price: "$49.99", retailer: "Amazon" },
  { productName: "Kellogg's Special K Protein Bar Chocolate Peanut Butter", brand: "Kellogg's", purchaseDate: "2023-05-10", price: "$8.99", retailer: "Amazon" },
  { productName: "LifeLock Identity Theft Protection Annual Plan", brand: "LifeLock", purchaseDate: "2022-03-15", price: "$149.99", retailer: "Amazon" },
  { productName: "Snapple Iced Tea Variety Pack 24ct", brand: "Snapple", purchaseDate: "2021-07-04", price: "$22.99", retailer: "Amazon" },
  { productName: "Samsung Galaxy S20 FE 5G 128GB Cloud Lavender", brand: "Samsung", purchaseDate: "2020-10-05", price: "$699.99", retailer: "Amazon" },
  { productName: "Red Bull Sugar Free Energy Drink 12pk", brand: "Red Bull", purchaseDate: "2021-12-01", price: "$19.99", retailer: "Amazon" },
  { productName: "Hefty Recycling Bags 30ct", brand: "Hefty", purchaseDate: "2022-05-10", price: "$12.99", retailer: "Amazon" },
  { productName: "Grubhub Food Delivery Order", brand: "Grubhub", purchaseDate: "2022-03-10", price: "$24.99", retailer: "Grubhub" },
  { productName: "Pacific Life Insurance Policy", brand: "Pacific Life", purchaseDate: "2017-06-01", price: "$0", retailer: "Pacific Life" },
  { productName: "G.Skill Trident Z DDR4 16GB Desktop RAM", brand: "G.Skill", purchaseDate: "2021-08-15", price: "$89.99", retailer: "Amazon" },
  { productName: "Wells Fargo PPP CARES Act Loan", brand: "Wells Fargo", purchaseDate: "2020-05-01", price: "$0", retailer: "Wells Fargo" },

];

// GET /api/items/:userId
router.get("/:userId", async (req, res) => {
  try {
    const db = await connectMongo();
    const items = await db
      .collection("user_items")
      .find({ userId: req.params.userId })
      .sort({ purchaseDate: -1 })
      .toArray();

    res.json({
      success: true,
      items,
      connected: items.length > 0,
      total: items.length,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/items/connect-amazon/:userId
// Simulates Amazon OAuth connect — creates fake purchase history in DB
router.post("/connect-amazon/:userId", async (req, res) => {
  try {
    const db = await connectMongo();
    const col = db.collection("user_items");

    // Don't duplicate if already connected
    const existing = await col.findOne({ userId: req.params.userId });
    if (existing) {
      const all = await col.find({ userId: req.params.userId }).toArray();
      return res.json({ success: true, items: all, total: all.length, alreadyConnected: true });
    }

    const docs = FAKE_AMAZON_ITEMS.map((item) => ({
      ...item,
      id: uuidv4(),
      userId: req.params.userId,
      source: "amazon",
      addedAt: new Date().toISOString(),
    }));

    await col.insertMany(docs);

    // Mark user as amazon connected
    await db.collection("users").updateOne(
      { _id: require("mongodb").ObjectId.createFromHexString(req.params.userId) },
      { $set: { amazonConnected: true, amazonConnectedAt: new Date().toISOString() } }
    );

    console.log(`[Items] Amazon connected for user ${req.params.userId} — ${docs.length} items added`);
    res.json({ success: true, items: docs, total: docs.length });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// POST /api/items/:userId — manually add items
router.post("/:userId", async (req, res) => {
  try {
    const { items } = req.body;
    if (!Array.isArray(items) || items.length === 0) {
      return res.status(400).json({ error: "items array required" });
    }
    const db = await connectMongo();
    const docs = items.map((item) => ({
      ...item,
      id: uuidv4(),
      userId: req.params.userId,
      addedAt: new Date().toISOString(),
    }));
    await db.collection("user_items").insertMany(docs);
    res.json({ success: true, inserted: docs.length });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
