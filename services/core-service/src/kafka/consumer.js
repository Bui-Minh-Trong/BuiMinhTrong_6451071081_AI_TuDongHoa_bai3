const { Kafka } = require('kafkajs');
const { v4: uuidv4 } = require('uuid');
const { analyzeComment } = require('../ai/analyzer');
const { applyRules } = require('../rules/automationRules');
const { isProcessed, markProcessed } = require('../store/eventStore');
const { publishReplyCommand } = require('./producer');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });

const kafka = new Kafka({
  clientId: 'core-service-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'core-service-group' });

async function startConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'raw_events', fromBeginning: false });
  console.log('[Kafka Consumer] Đã subscribe thành công topic: raw_events');

  await consumer.run({
    eachMessage: async ({ message }) => {
      let rawPayload;
      try {
        rawPayload = JSON.parse(message.value.toString());
      } catch (err) {
        console.error('[Kafka Consumer] Lỗi parse JSON payload thô. Skip tin nhắn này.', err.message);
        return;
      }

      const { event_id, message: commentText } = rawPayload;

      if (!event_id) {
        console.warn('[Kafka Consumer] Tin nhắn thiếu event_id. Skip.');
        return;
      }

      // Kiểm tra chống xử lý trùng lặp tin nhắn (Idempotency check)
      if (isProcessed(event_id)) {
        console.warn(`[Idempotency] Event "${event_id}" đã được xử lý trước đó. Bỏ qua tin nhắn trùng.`);
        return;
      }

      console.log(`\n=== Xử lý raw_event [${event_id}] ===`);
      console.log(`[Kafka Consumer] Nội dung comment: "${commentText}"`);

      try {
        // Gọi AI phân tích (đã được bọc Circuit Breaker & Retry)
        const aiAnalysis = await analyzeComment(commentText);
        console.log(`[Kafka Consumer] Kết quả phân tích AI:`, JSON.stringify(aiAnalysis, null, 2));

        // Áp dụng bộ luật tự động hóa để ra quyết định action
        const actionDecision = applyRules(aiAnalysis);
        console.log(`[Kafka Consumer] Quyết định xử lý:`, JSON.stringify(actionDecision, null, 2));

        // Gửi command phản hồi đi
        const commandId = `cmd_${uuidv4()}`;
        await publishReplyCommand(commandId, event_id, actionDecision);

        // Lưu dấu đã xử lý thành công vào store
        markProcessed(event_id);
        console.log(`=== Hoàn tất xử lý event_id: [${event_id}] ===`);

      } catch (error) {
        console.error(`[Kafka Consumer] Lỗi khi xử lý event "${event_id}":`, error.message);
      }
    }
  });
}

module.exports = { startConsumer };
