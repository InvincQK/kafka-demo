package me.khanhtq.demokafka.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import me.khanhtq.demokafka.dto.LogEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Service quản lý SSE connections và broadcast log events tới frontend.
 * Sử dụng CopyOnWriteArrayList để thread-safe khi nhiều consumer ghi log đồng
 * thời.
 */
@Service
public class EventLogService {

    private static final Logger log = LoggerFactory.getLogger(EventLogService.class);
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final ObjectMapper objectMapper;

    public EventLogService(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Đăng ký SSE emitter mới khi client connect.
     */
    public SseEmitter createEmitter() {
        SseEmitter emitter = new SseEmitter(0L); // No timeout
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        log.info("New SSE client connected. Total clients: {}", emitters.size());
        return emitter;
    }

    /**
     * Broadcast log event tới tất cả connected clients.
     */
    public void broadcast(LogEvent event) {
        log.debug("[{}] {} - {}: {}", event.scenario(), event.level(), event.source(), event.message());

        List<SseEmitter> deadEmitters = new java.util.ArrayList<>();
        for (SseEmitter emitter : emitters) {
            try {
                String json = objectMapper.writeValueAsString(event);
                emitter.send(SseEmitter.event()
                        .name("log")
                        .data(json));
            } catch (IOException e) {
                deadEmitters.add(emitter);
            }
        }
        emitters.removeAll(deadEmitters);
    }

    // Convenience methods
    public void info(String scenario, String source, String message) {
        broadcast(LogEvent.info(scenario, source, message));
    }

    public void warn(String scenario, String source, String message) {
        broadcast(LogEvent.warn(scenario, source, message));
    }

    public void error(String scenario, String source, String message) {
        broadcast(LogEvent.error(scenario, source, message));
    }

    public void success(String scenario, String source, String message) {
        broadcast(LogEvent.success(scenario, source, message));
    }
}
