// SSE registry — maps jobId → Set of response streams
const registry = new Map();

function registerSSE(jobId, res) {
  if (!registry.has(jobId)) registry.set(jobId, new Set());
  registry.get(jobId).add(res);
  console.log(`[SSE] Client connected for job ${jobId} (total: ${registry.get(jobId).size})`);
}

function unregisterSSE(jobId, res) {
  const clients = registry.get(jobId);
  if (clients) {
    clients.delete(res);
    if (clients.size === 0) registry.delete(jobId);
  }
}

function getJobSSE(jobId) {
  return registry.get(jobId);
}

module.exports = { registerSSE, unregisterSSE, getJobSSE };
