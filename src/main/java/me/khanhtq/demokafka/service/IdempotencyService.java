package me.khanhtq.demokafka.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Service kiểm tra idempotency bằng cách lưu message ID đã xử lý.
 * 
 * TRONG THỰC TẾ:
 * - Nên dùng database (Redis/DB) thay vì in-memory Set
 * - Cần TTL mechanism để tránh memory leak
 * - Có thể dùng unique constraint trong DB
 * 
 * Ở đây dùng ConcurrentHashMap.newKeySet() cho đơn giản (demo purpose).
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    private final Set<String> processedIds = ConcurrentHashMap.newKeySet();

    /**
     * Kiểm tra và đánh dấu message đã xử lý.
     * 
     * @return true nếu message chưa được xử lý (OK to process)
     *         false nếu message đã xử lý rồi (DUPLICATE)
     */
    public boolean tryProcess(String messageId) {
        boolean isNew = processedIds.add(messageId);
        if (!isNew) {
            log.warn("Duplicate message detected: {}", messageId);
        }
        return isNew;
    }

    /**
     * Reset trạng thái (cho demo purpose).
     */
    public void reset() {
        processedIds.clear();
        log.info("Idempotency store cleared");
    }

    public int getProcessedCount() {
        return processedIds.size();
    }
}
