// Lưu tạm event_id trong RAM để check trùng lặp (Idempotency)
const processedEvents = new Set();

function isProcessed(eventId) {
  return processedEvents.has(eventId);
}

function markProcessed(eventId) {
  processedEvents.add(eventId);
}

module.exports = {
  isProcessed,
  markProcessed
};
