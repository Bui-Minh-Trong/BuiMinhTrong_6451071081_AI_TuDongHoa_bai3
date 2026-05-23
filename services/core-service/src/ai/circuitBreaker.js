// Quản lý trạng thái Circuit Breaker để tránh spam gọi API khi Claude bị lỗi hàng loạt
class CircuitBreaker {
  constructor() {
    this.state = 'CLOSED'; // CLOSED, OPEN, HALF_OPEN
    this.failureCount = 0;
    this.failureThreshold = 5; // Bị lỗi 5 lần liên tiếp sẽ ngắt mạch
    this.cooldownPeriod = 30000; // Thời gian chờ 30 giây để thử lại
    this.lastStateChange = Date.now();
  }

  // Bọc hàm gọi API để kiểm soát lỗi
  async execute(apiCall) {
    this.checkState();

    if (this.state === 'OPEN') {
      const cooldownRemaining = Math.round((this.cooldownPeriod - (Date.now() - this.lastStateChange)) / 1000);
      throw new Error(`Circuit breaker đang OPEN. Blocked gọi AI. Còn ${cooldownRemaining}s cooldown.`);
    }

    try {
      const result = await apiCall();
      this.onSuccess();
      return result;
    } catch (error) {
      this.onFailure(error);
      throw error;
    }
  }

  // Tự động chuyển từ OPEN sang HALF_OPEN nếu hết thời gian cooldown
  checkState() {
    if (this.state === 'OPEN') {
      const now = Date.now();
      if (now - this.lastStateChange >= this.cooldownPeriod) {
        this.setState('HALF_OPEN');
      }
    }
  }

  setState(newState) {
    const oldState = this.state;
    this.state = newState;
    this.lastStateChange = Date.now();
    console.log(`[CircuitBreaker] Chuyển trạng thái: ${oldState} -> ${newState}`);
  }

  onSuccess() {
    this.failureCount = 0;
    if (this.state === 'HALF_OPEN') {
      console.log('[CircuitBreaker] Thử nghiệm gọi AI thành công. Reset về CLOSED.');
      this.setState('CLOSED');
    }
  }

  onFailure(error) {
    this.failureCount++;
    console.warn(`[CircuitBreaker] Gọi API lỗi (${this.failureCount}/${this.failureThreshold}). Chi tiết: ${error.message}`);
    
    if (this.state === 'HALF_OPEN' || this.failureCount >= this.failureThreshold) {
      console.error(`[CircuitBreaker] Quá giới hạn lỗi cho phép. Kích hoạt OPEN state.`);
      this.setState('OPEN');
    }
  }
}

module.exports = new CircuitBreaker();
