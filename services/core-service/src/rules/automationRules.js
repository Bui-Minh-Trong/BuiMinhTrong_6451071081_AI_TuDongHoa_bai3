// Bộ luật tự động phản hồi dựa trên kết quả phân tích của AI
function applyRules(aiResult) {
  let action = 'queue_review';
  let replyText = '';

  // Luật 1: Nếu chứa link lạ -> ẩn bình luận và đưa vào review
  if (aiResult.has_suspicious_link === true || aiResult.has_suspicious_link === 'true') {
    action = 'hide_and_review';
  }
  // Luật 2: Nếu là spam quảng cáo -> ẩn luôn
  else if (aiResult.is_spam === true || aiResult.is_spam === 'true') {
    action = 'hide';
  }
  // Luật 3: Khách hàng chê/tiêu cực -> auto phản hồi xin lỗi
  else if (aiResult.sentiment === 'negative') {
    action = 'reply';
    replyText = 'Rất xin lỗi vì trải nghiệm chưa tốt, bên mình sẽ kiểm tra ngay.';
  }
  // Luật 4: Khách hàng khen/tích cực -> auto cảm ơn
  else if (aiResult.sentiment === 'positive') {
    action = 'reply';
    replyText = 'Cảm ơn bạn đã ủng hộ shop!';
  }
  // Luật 5: Khách hỏi giá -> auto nhắn inbox
  else if (aiResult.intent === 'ask_price') {
    action = 'reply';
    replyText = 'Mời bạn inbox cho shop để nhận báo giá chi tiết nhé!';
  }
  // Luật 6: Các trường hợp khác -> đưa vào hàng đợi review thủ công
  else {
    action = 'queue_review';
  }

  return {
    action,
    reply_text: replyText || aiResult.reply_text || '',
    intent: aiResult.intent || 'other',
    sentiment: aiResult.sentiment || 'neutral',
    reason: `Evaluated: action = ${action} (Intent: ${aiResult.intent}, Sentiment: ${aiResult.sentiment})`
  };
}

module.exports = { applyRules };
