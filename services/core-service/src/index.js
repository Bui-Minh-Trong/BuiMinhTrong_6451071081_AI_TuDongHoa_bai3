const { connectProducer } = require('./kafka/producer');
const { startConsumer } = require('./kafka/consumer');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../.env') });

async function init() {
  console.log('--------------------------------------------------');
  console.log('Khởi chạy Facebook Page Management Core Service...');
  console.log(`Kafka Broker: ${process.env.KAFKA_BROKER || 'localhost:9092'}`);
  console.log('--------------------------------------------------');

  // Khởi động producer để gửi kết quả phân tích
  await connectProducer();

  // Khởi động consumer để lắng nghe raw_events
  await startConsumer();

  console.log('[Core Service] Hệ thống sẵn sàng! Đang lắng nghe stream sự kiện...');
}

// Lắng nghe tín hiệu tắt app để shutdown an toàn
process.on('SIGINT', () => {
  console.log('\nNhận tín hiệu kết thúc. Đang dừng dịch vụ...');
  process.exit(0);
});

init().catch(err => {
  console.error('[Core Service] Lỗi khởi động nghiêm trọng:', err);
  process.exit(1);
});
