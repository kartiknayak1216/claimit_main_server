const { Router } = require("express");
const { connectMongo } = require("../../config/mongo");

const router = Router();

// POST /api/auth/login
// If user exists by email → return them. If not → create and return.
// No passwords. No JWT. Dead simple for MVP.
router.post("/login", async (req, res) => {
  try {
    const { email, name } = req.body;
    if (!email) return res.status(400).json({ error: "email is required" });

    const db = await connectMongo();
    const users = db.collection("users");

    let user = await users.findOne({ email });

    if (!user) {
      const result = await users.insertOne({
        email,
        name: name || email.split("@")[0],
        profile: {},
        createdAt: new Date().toISOString(),
      });
      user = await users.findOne({ _id: result.insertedId });
      console.log(`[Auth] New user created: ${email}`);
    } else {
      console.log(`[Auth] Existing user logged in: ${email}`);
    }

    res.json({ success: true, user });
  } catch (err) {
    console.error("[Auth] Error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
