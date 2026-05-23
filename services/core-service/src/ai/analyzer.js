const axios = require('axios');
const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });
const circuitBreaker = require('./circuitBreaker');

// Hàm giả lập phân tích comment dựa trên từ khóa tiếng Việt (dùng khi không cấu hình API Key thật)
function mockAnalyzeComment(message) {
  const lowerMsg = message.toLowerCase();
  
  let intent = 'other';
  let sentiment = 'neutral';
  let is_spam = false;
  let has_suspicious_link = false;
  let suggested_action = 'queue_review';
  let reply_text = '';

  // Check link nghi ngờ quảng cáo/spam
  if (lowerMsg.includes('http://') || lowerMsg.includes('https://') || lowerMsg.includes('www.') || lowerMsg.includes('.com') || lowerMsg.includes('.vn')) {
    has_suspicious_link = true;
    suggested_action = 'hide_and_review';
  }
  // Check từ khóa spam bán hàng
  else if (
    lowerMsg.includes('bán hàng') || lowerMsg.includes('ban hang') || 
    lowerMsg.includes('quảng cáo') || lowerMsg.includes('quang cao') || 
    lowerMsg.includes('việc làm') || lowerMsg.includes('viec lam') || 
    lowerMsg.includes('nhận quà') || lowerMsg.includes('nhan qua') || 
    lowerMsg.includes('tuyển dụng') || lowerMsg.includes('tuyen dung')
  ) {
    is_spam = true;
    suggested_action = 'hide';
  }
  // Check comment tiêu cực -> auto xin lỗi
  else if (
    lowerMsg.includes('tệ') || lowerMsg.includes('te') || 
    lowerMsg.includes('dở') || lowerMsg.includes('do') || 
    lowerMsg.includes('chậm') || lowerMsg.includes('cham') || 
    lowerMsg.includes('chờ lâu') || lowerMsg.includes('cho lau') || 
    lowerMsg.includes('thất vọng') || lowerMsg.includes('that vong') || 
    lowerMsg.includes('bực') || lowerMsg.includes('buc')
  ) {
    sentiment = 'negative';
    suggested_action = 'reply';
    reply_text = 'Rất xin lỗi vì trải nghiệm chưa tốt, bên mình sẽ kiểm tra ngay.';
  }
  // Check comment tích cực -> auto cảm ơn
  else if (
    lowerMsg.includes('tốt') || lowerMsg.includes('tot') || 
    lowerMsg.includes('hay') || 
    lowerMsg.includes('cảm ơn') || lowerMsg.includes('cam on') || 
    lowerMsg.includes('like') || lowerMsg.includes('yêu') || lowerMsg.includes('yeu') || 
    lowerMsg.includes('ưng ý') || lowerMsg.includes('ung y') || 
    lowerMsg.includes('ok') || lowerMsg.includes('tuyệt') || lowerMsg.includes('tuyet')
  ) {
    sentiment = 'positive';
    suggested_action = 'reply';
    reply_text = 'Cảm ơn bạn đã ủng hộ shop!';
  }
  // Check hỏi giá sản phẩm -> hướng dẫn inbox
  else if (
    lowerMsg.includes('giá') || lowerMsg.includes('gia') || 
    lowerMsg.includes('nhiêu') || lowerMsg.includes('nhieu') || 
    lowerMsg.includes('bao tiền') || lowerMsg.includes('bao tien') || 
    lowerMsg.includes('ib') || lowerMsg.includes('inbox') || 
    lowerMsg.includes('cost') || lowerMsg.includes('đô') || lowerMsg.includes('do')
  ) {
    intent = 'ask_price';
    suggested_action = 'reply';
    reply_text = 'Mời bạn inbox cho shop để nhận báo giá chi tiết nhé!';
  }

  console.log(`[AI Mock Mode] Phân tích: "${message}" -> Result: { sentiment: "${sentiment}", intent: "${intent}", action: "${suggested_action}" }`);
  
  return {
    intent,
    sentiment,
    is_spam,
    has_suspicious_link,
    suggested_action,
    reply_text
  };
}

// Gọi API Anthropic Claude với cơ chế tự động thử lại (Retry + Backoff) khi gặp lỗi mạng/timeout
async function callAiWithRetry(message, attempt = 0) {
  const maxRetries = 3;
  const url = 'https://api.anthropic.com/v1/messages';
  const apiKey = process.env.ANTHROPIC_API_KEY;

  // Nếu không có API Key thì tự động chạy bằng mock offline để test demo
  if (!apiKey || apiKey === 'your_actual_anthropic_api_key_here') {
    return mockAnalyzeComment(message);
  }

  try {
    const response = await axios.post(
      url,
      {
        model: 'claude-sonnet-4-20250514',
        max_tokens: 1000,
        messages: [
          {
            role: 'user',
            content: `Analyze the following Facebook comment and respond ONLY with a raw JSON object. Do not include markdown code block formatting (such as \`\`\`json) or any other conversational text.

JSON Schema to return:
{
  "intent": "ask_price" | "complaint" | "spam" | "positive_feedback" | "other",
  "sentiment": "positive" | "neutral" | "negative",
  "is_spam": boolean,
  "has_suspicious_link": boolean,
  "suggested_action": "reply" | "hide" | "hide_and_review" | "queue_review",
  "reply_text": "string"
}

Comment: "${message}"`
          }
        ]
      },
      {
        headers: {
          'x-api-key': apiKey,
          'anthropic-version': '2023-06-01',
          'content-type': 'application/json'
        },
        timeout: 10000 // Timeout 10 giây
      }
    );

    const rawText = response.data.content[0].text.trim();
    const jsonString = rawText.replace(/^```json\s*/i, '').replace(/```$/, '').trim();
    return JSON.parse(jsonString);

  } catch (error) {
    const isTimeout = error.code === 'ECONNABORTED' || error.message.includes('timeout');
    const is5xx = error.response && error.response.status >= 500 && error.response.status < 600;
    const isNetworkError = !error.response && error.request;
    
    // Chỉ retry đối với các lỗi tạm thời (mạng, timeout, 5xx)
    const isRetryable = isTimeout || is5xx || isNetworkError;

    if (isRetryable && attempt < maxRetries) {
      const delay = 1000 * Math.pow(2, attempt); // Delay tăng dần: 1s, 2s, 4s
      console.warn(`[AI Analyzer] Gọi API lỗi tạm thời. Retry lần ${attempt + 1}/${maxRetries} sau ${delay}ms... Lỗi: ${error.message}`);
      
      await new Promise(resolve => setTimeout(resolve, delay));
      return callAiWithRetry(message, attempt + 1);
    }

    console.error(`[AI Analyzer] Gặp lỗi vĩnh viễn hoặc đã hết số lần retry.`);
    throw error;
  }
}

// Hàm chính để phân tích comment, được bảo vệ bởi Circuit Breaker
async function analyzeComment(message) {
  return circuitBreaker.execute(() => callAiWithRetry(message));
}

module.exports = { analyzeComment };
