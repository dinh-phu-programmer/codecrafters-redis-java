package entities;

import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public record Record(String id, Map<String, String> data, ScheduledExecutorService scheduler) {

    public String get(String key) {
        if (data.containsKey(key)) {
            String value = data.get(key);
            return "$" + value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + "\r\n" + value + "\r\n";
        }
        return "$-1\r\n";
    }

    public void set(String key, String value) {
        set(key, value, null, 0);
    }

    public void set(String key, String value, String expiredKey, long expiredTime) {
        this.data.put(key, value);
        if (expiredKey != null) {
            TimeUnit timeExpired = switch (expiredKey.toUpperCase()) {
                case "EX" -> TimeUnit.SECONDS;
                case "PX" -> TimeUnit.MILLISECONDS;
                default -> null;
            };
            if (timeExpired != null) {
                scheduler.schedule(() -> {
                    data.remove(key, value);
                }, expiredTime, timeExpired);
            }

        }
    }
}
