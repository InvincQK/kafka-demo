package me.khanhtq.demokafka.controller;

import me.khanhtq.demokafka.service.EventLogService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * SSE (Server-Sent Events) Controller.
 * Frontend connect tới /api/events để nhận realtime log stream.
 * 
 * SSE vs WebSocket:
 * - SSE: Đơn giản, unidirectional (server → client), auto-reconnect
 * - WebSocket: Bidirectional, phức tạp hơn
 * - Cho use case này (chỉ cần push logs) → SSE là đủ
 */
@RestController
@CrossOrigin(origins = "*")
public class SseController {

    private final EventLogService eventLogService;

    public SseController(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    @GetMapping(value = "/api/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamEvents() {
        return eventLogService.createEmitter();
    }
}
