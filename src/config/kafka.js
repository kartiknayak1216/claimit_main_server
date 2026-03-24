require("dotenv").config();
const { Kafka } = require("kafkajs");
const fs = require("fs");
const path = require("path");

function parseBrokers(raw) {
  if (!raw || typeof raw !== "string") return [];
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function assertValidBrokers(brokers) {
  if (!brokers.length) {
    throw new Error("KAFKA_BROKER is missing. Set it to host:port (or comma-separated list).");
  }
  const invalid = brokers.filter((b) => /\s/.test(b));
  if (invalid.length) {
    throw new Error(
      `KAFKA_BROKER contains whitespace (likely a copy/paste issue): ${invalid.join(", ")}`
    );
  }
}

function readPem(filePath) {
  return fs.readFileSync(filePath, "utf-8");
}

function resolveCertPath(envKey, fallbackRelativePath) {
  const fromEnv = process.env[envKey]?.trim();
  if (fromEnv) return path.isAbsolute(fromEnv) ? fromEnv : path.resolve(process.cwd(), fromEnv);
  return path.join(__dirname, fallbackRelativePath);
}

const brokers = parseBrokers(process.env.KAFKA_BROKER);
assertValidBrokers(brokers);

const sslEnabled = (process.env.KAFKA_SSL ?? "true").toLowerCase() === "true";
const ssl =
  sslEnabled &&
  {
    rejectUnauthorized: (process.env.KAFKA_SSL_REJECT_UNAUTHORIZED ?? "true").toLowerCase() === "true",
    ca: [readPem(resolveCertPath("KAFKA_SSL_CA_PATH", "../../certs/ca.pem"))],
    key: readPem(resolveCertPath("KAFKA_SSL_KEY_PATH", "../../certs/service.key")),
    cert: readPem(resolveCertPath("KAFKA_SSL_CERT_PATH", "../../certs/service.cert")),
  };

const saslMechanism = process.env.KAFKA_SASL_MECHANISM?.trim();
const saslUsername = process.env.KAFKA_SASL_USERNAME?.trim();
const saslPassword = process.env.KAFKA_SASL_PASSWORD?.trim();
const sasl =
  saslMechanism && saslUsername && saslPassword
    ? { mechanism: saslMechanism, username: saslUsername, password: saslPassword }
    : undefined;

const kafka = new Kafka({
  clientId: "claimit-scraper",
  brokers,
  ssl,
  sasl,
  connectionTimeout: Number(process.env.KAFKA_CONNECTION_TIMEOUT_MS ?? 15000),
  authenticationTimeout: Number(process.env.KAFKA_AUTH_TIMEOUT_MS ?? 15000),
});

module.exports = kafka;
