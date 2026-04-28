package me.khanhtq.demokafka.dto;

/**
 * Wrapper cho log events gửi qua SSE tới frontend.
 */
public record LogEvent(
        String scenario,
        String level,
        String source,
        String message,
        long timestamp) {
    public static LogEvent info(String scenario, String source, String message) {
        return new LogEvent(scenario, "INFO", source, message, System.currentTimeMillis());
    }

    public static LogEvent warn(String scenario, String source, String message) {
        return new LogEvent(scenario, "WARN", source, message, System.currentTimeMillis());
    }

    public static LogEvent error(String scenario, String source, String message) {
        return new LogEvent(scenario, "ERROR", source, message, System.currentTimeMillis());
    }

    public static LogEvent success(String scenario, String source, String message) {
        return new LogEvent(scenario, "SUCCESS", source, message, System.currentTimeMillis());
    }
}
