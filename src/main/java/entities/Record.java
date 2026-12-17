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

    /**
     * Atomically increments the integer stored at {@code key} by 1 and returns the new value.
     *
     * ConcurrentHashMap.compute() holds the per-key bin lock for the whole read-modify-write, so
     * concurrent INCRs on the same key can never lose an update, and different keys never contend.
     * If the lambda throws, the mapping is left untouched (no partial write).
     *
     * @throws NumberFormatException if the current value is not a base-10 64-bit integer
     * @throws ArithmeticException   if the increment would overflow a signed 64-bit long
     */
    public long incr(String key) {
        long[] result = new long[1]; // lambda can't assign to a local; one-element array carries the result out
        data.compute(key, (k, current) -> {
            long base = current == null ? 0L : Long.parseLong(current); // missing key behaves as 0 -> becomes 1
            result[0] = Math.addExact(base, 1L);                        // throws on Long.MAX_VALUE instead of wrapping
            return Long.toString(result[0]);
        });
        return result[0];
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
