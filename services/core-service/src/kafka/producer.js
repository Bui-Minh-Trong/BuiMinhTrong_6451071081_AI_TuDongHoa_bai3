const { Kafka } = require('kafkajs');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });

const kafka = new Kafka({
  clientId: 'core-service-producer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const producer = kafka.producer();

async function connectProducer() {
  try {
    await producer.connect();
    console.log('[Kafka Producer] Đã kết nối với Kafka broker.');
  } catch (error) {
    console.error('[Kafka Producer] Lỗi kết nối Kafka:', error);
    process.exit(1);
  }
}

// Bắn command xử lý kết quả lên topic reply_commands để backend-api tiêu thụ
async function publishReplyCommand(commandId, eventId, actionConfig) {
  const payload = {
    schema_version: 1,
    command_id: commandId,
    event_id: eventId,
    action: actionConfig.action,
    payload: {
      reply_text: actionConfig.reply_text,
      sentiment: actionConfig.sentiment,
      intent: actionConfig.intent
    },
    metadata: {
      source: 'core-service',
      processed_at: new Date().toISOString(),
      evaluation_details: actionConfig.reason
    }
  };

  await producer.send({
    topic: 'reply_commands',
    messages: [
      {
        key: eventId,
        value: JSON.stringify(payload)
      }
    ]
  });

  console.log(`[Kafka Producer] Đã publish command "${commandId}" cho event "${eventId}" vào reply_commands`);
}

module.exports = {
  connectProducer,
  publishReplyCommand
};
