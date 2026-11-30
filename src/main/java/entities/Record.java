package entities;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public record Record(String id, Map<String, String> data, ScheduledExecutorService scheduler) {

    public Record(String id, Map<String, String> data) {
        this(id, data, Executors.newScheduledThreadPool(2));
    }

    public String get(String key) {
        if (data.containsKey(key)) {
            String value = data.get(key);
            return "$" + value.length() + "\r\n" + value + "\r\n";
        }
        return "$-1\r\n";
    }

    public void set(String key, String value) {
        set(key, value, null, 0);
    }

    public void set(String key, String value, String expiredKey, long expiredTime) {
        this.data.putIfAbsent(key, value);
        if (expiredKey != null) {
            TimeUnit timeExpired = switch (expiredKey.toUpperCase()) {
                case "EX" -> TimeUnit.SECONDS;
                case "PX" -> TimeUnit.MILLISECONDS;
                default -> null;
            };
            if (timeExpired != null) {
                scheduler.schedule(() -> {
                    data.remove(key);
                }, expiredTime, timeExpired);
            }

        }
    }
}
