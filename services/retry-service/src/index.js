const { Kafka } = require('kafkajs');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../.env') });

const kafka = new Kafka({
  clientId: 'retry-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'retry-service-group' });

const MAX_RETRIES = 3;

// Phân tích xem lỗi có phải lỗi vĩnh viễn không (như lỗi token, phân quyền)
function isPermanentError(errorMsg) {
  if (!errorMsg) return false;
  const lowerMsg = errorMsg.toLowerCase();
  
  // Lỗi về auth, token, phân quyền, validate sai thì không cần retry làm gì
  return (
    lowerMsg.includes('oauth') ||
    lowerMsg.includes('token') ||
    lowerMsg.includes('auth') ||
    lowerMsg.includes('permission') ||
    lowerMsg.includes('validate')
  );
}

// Xử lý logic retry khi backend gửi API lỗi
async function processFailedCommand(failedPayload) {
  const { command_id, event_id, retry_count, last_error, payload } = failedPayload;
  
  if (!command_id) {
    console.warn('[Retry Service] Payload lỗi không có command_id. Bỏ qua.');
    return;
  }

  // Lỗi vĩnh viễn (như OAuth token die) -> bay thẳng vào hàng đợi chết (DLQ)
  if (isPermanentError(last_error)) {
    console.error(`[Retry Service] Phát hiện lỗi vĩnh viễn: "${last_error}". Đẩy thẳng vào DLQ.`);
    await sendToDeadLetterQueue(failedPayload, `Permanent Failure: ${last_error}`);
    return;
  }

  // Quá số lần thử lại -> đưa vào DLQ
  if (retry_count >= MAX_RETRIES) {
    console.warn(`[Retry Service] Vượt quá giới hạn retry tối đa (${MAX_RETRIES}). Đẩy vào DLQ.`);
    await sendToDeadLetterQueue(failedPayload, `Exceeded max retry limits. Last Error: ${last_error}`);
    return;
  }

  // Tính toán thời gian delay theo cấp số nhân (Backoff: 1s, 2s, 4s...)
  const delayMs = 1000 * Math.pow(2, retry_count - 1);
  console.log(`[Retry Service] Lên lịch retry lần ${retry_count + 1} cho command "${command_id}" sau ${delayMs}ms. Lỗi: "${last_error}"`);

  // Chờ đủ thời gian delay bằng setTimeout để tránh làm nghẽn luồng xử lý Kafka
  setTimeout(async () => {
    try {
      const nextPayload = {
        ...failedPayload,
        retry_count: retry_count + 1
      };

      await producer.send({
        topic: 'send_retry',
        messages: [{ key: event_id, value: JSON.stringify(nextPayload) }]
      });

      console.log(`[Retry Service] Đã gửi lại command "${command_id}" (lần ${retry_count + 1}) lên topic: send_retry`);
    } catch (err) {
      console.error(`[Retry Service] Lỗi khi gửi lại command "${command_id}":`, err.message);
    }
  }, delayMs);
}

// Gửi tin nhắn lỗi không thể xử lý vào Dead Letter Queue (DLQ)
async function sendToDeadLetterQueue(failedPayload, reason) {
  const dlqPayload = {
    original_message: failedPayload,
    dlq_metadata: {
      failed_at: new Date().toISOString(),
      reason: reason,
      origin_topic: 'send_failed',
      source_service: 'retry-service'
    }
  };

  try {
    await producer.send({
      topic: 'dead_letter',
      messages: [{ key: failedPayload.event_id, value: JSON.stringify(dlqPayload) }]
    });
    console.log(`\x1b[31m[Retry Service] [DLQ SUCCESS] Đã lưu command "${failedPayload.command_id}" vào dead_letter\x1b[0m`);
  } catch (err) {
    console.error(`[Retry Service] Lỗi nghiêm trọng, không thể lưu tin nhắn vào DLQ:`, err.message);
  }
}

async function start() {
  console.log('--------------------------------------------------');
  console.log('Khởi chạy Facebook Page Management Retry Service...');
  console.log(`Kafka Broker: ${process.env.KAFKA_BROKER || 'localhost:9092'}`);
  console.log('--------------------------------------------------');

  await producer.connect();
  await consumer.connect();

  await consumer.subscribe({ topic: 'send_failed', fromBeginning: false });
  console.log('[Retry Service] Đã subscribe thành công topic: send_failed');

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const failedPayload = JSON.parse(message.value.toString());
        await processFailedCommand(failedPayload);
      } catch (err) {
        console.error('[Retry Service] Lỗi parse JSON payload lỗi:', err.message);
      }
    }
  });

  console.log('[Retry Service] Hệ thống sẵn sàng! Đang lắng nghe stream tin nhắn lỗi...');
}

// Graceful shutdown
process.on('SIGINT', () => {
  console.log('\nNhận tín hiệu kết thúc. Đang dừng dịch vụ...');
  process.exit(0);
});

start().catch(err => {
  console.error('[Retry Service] Lỗi khởi động nghiêm trọng:', err);
  process.exit(1);
});
