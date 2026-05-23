const { Kafka } = require('kafkajs');
const readline = require('readline');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '.env') });

const kafka = new Kafka({
  clientId: 'interactive-test-producer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const producer = kafka.producer();

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout
});

const menu = `
============================================================
       HỆ THỐNG MENU KIỂM THỬ TỰ ĐỘNG - KAFKA DEMO
============================================================
[1] -> Test AI: Gửi bình luận hỏi giá (Có dấu/Không dấu)
       (Mẫu: "Shop oi gia bao nhieu?")
[2] -> Test AI: Gửi bình luận Tích cực (Auto cảm ơn)
       (Mẫu: "Sản phẩm tốt quá shop ơi!")
[3] -> Test AI: Gửi bình luận Tiêu cực (Auto xin lỗi)
       (Mẫu: "giao hang cham qua te that su")
[4] -> Test AI: Gửi bình luận chứa Link lạ (Spam -> Ẩn và review)
       (Mẫu: "Xem ngay tai day http://rua-tien-lua-dao.com")
[5] -> Test Idempotency: Gửi 2 tin nhắn trùng ID "evt_dup_999" liên tiếp
[6] -> Test Retry Service: Gửi lỗi Facebook API (Timeout -> Retry 3 lần -> DLQ)
[0] -> Thoát chương trình
============================================================
Chọn chức năng (0-6): `;

async function sendRawEvent(eventId, message) {
  const event = {
    schema_version: 1,
    event_id: eventId,
    event_type: 'comment_created',
    page_id: '123456789',
    post_id: 'post_001',
    comment_id: `cmt_${eventId}`,
    user_id: 'user_001',
    message: message,
    created_at: new Date().toISOString()
  };

  await producer.send({
    topic: 'raw_events',
    messages: [{ key: eventId, value: JSON.stringify(event) }]
  });
  console.log(`\n\x1b[32m[KAFKA] Đã gửi raw_event thành công lên Kafka! Message: "${message}"\x1b[0m`);
}

async function sendFailedEvent(commandId, errorMsg, retryCount) {
  const failedEvent = {
    schema_version: 1,
    command_id: commandId,
    event_id: `evt_${commandId}`,
    retry_count: retryCount,
    last_error: errorMsg,
    payload: {
      action: 'reply',
      reply_text: 'Cảm ơn khách'
    }
  };

  await producer.send({
    topic: 'send_failed',
    messages: [{ key: commandId, value: JSON.stringify(failedEvent) }]
  });
  console.log(`\n\x1b[31m[KAFKA] Đã gửi tin nhắn lỗi vào send_failed thành công! Error: "${errorMsg}" (Retry: ${retryCount})\x1b[0m`);
}

async function handleChoice(choice) {
  const uniqueId = 'evt_' + Math.floor(Math.random() * 10000);
  switch (choice.trim()) {
    case '1':
      await sendRawEvent(uniqueId, 'Shop oi gia bao nhieu?');
      break;
    case '2':
      await sendRawEvent(uniqueId, 'Sản phẩm tốt quá shop ơi!');
      break;
    case '3':
      await sendRawEvent(uniqueId, 'giao hang cham qua te that su');
      break;
    case '4':
      await sendRawEvent(uniqueId, 'Nhận quà miễn phí click ngay: https://quatangdocphai.com');
      break;
    case '5':
      console.log('\n--- Bắt đầu gửi tin nhắn trùng lặp (Idempotency) ---');
      console.log('Gửi lần 1...');
      await sendRawEvent('evt_dup_999', 'Sản phẩm rất tuyệt vời');
      console.log('Chờ 2 giây...');
      await new Promise(r => setTimeout(r, 2000));
      console.log('Gửi lần 2 trùng ID "evt_dup_999"...');
      await sendRawEvent('evt_dup_999', 'Sản phẩm rất tuyệt vời');
      break;
    case '6':
      console.log('\n--- Bắt đầu Test Retry Service (Exponential Backoff -> DLQ) ---');
      const cmdId = 'cmd_' + Math.floor(Math.random() * 10000);
      
      console.log('Gửi lỗi lần 1 (retry_count: 1)...');
      await sendFailedEvent(cmdId, 'Facebook API timeout connection', 1);
      
      console.log('Chờ 3 giây để xem log Retry Service...');
      await new Promise(r => setTimeout(r, 3000));

      console.log('Gửi lỗi lần 2 (retry_count: 2)...');
      await sendFailedEvent(cmdId, 'Facebook API timeout connection', 2);
      
      console.log('Chờ 4 giây để xem log Retry Service...');
      await new Promise(r => setTimeout(r, 4000));

      console.log('Gửi lỗi lần 3 (retry_count: 3) -> Sẽ đi thẳng vào DLQ...');
      await sendFailedEvent(cmdId, 'Facebook API timeout connection', 3);
      break;
    case '0':
      console.log('Tạm biệt!');
      rl.close();
      await producer.disconnect();
      process.exit(0);
    default:
      console.log('Lựa chọn không hợp lệ, vui lòng chọn từ 0 đến 6.');
  }
  showMenu();
}

function showMenu() {
  rl.question(menu, handleChoice);
}

async function start() {
  console.log('Đang kết nối Kafka Producer...');
  await producer.connect();
  console.log('Kết nối thành công!');
  showMenu();
}

start().catch(console.error);
