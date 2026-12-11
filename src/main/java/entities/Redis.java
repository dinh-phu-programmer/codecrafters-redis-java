package entities;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

public class Redis {
    //    private static final Map<String, LISTS> clientLists = new HashMap<>();
    private static final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    //    private static final Map<String, LISTS>  listsMap = new HashMap<>();
    private static final LISTS redisLists = new LISTS("global", new ConcurrentHashMap<>());
    private static final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(5);
    private static final Record stringStore = new Record("global", new ConcurrentHashMap<>(), scheduler);
    private final int PORT = 6379;
    private final Lock lock = new ReentrantLock();
    private final Condition threadCondition = lock.newCondition();
    private final Map<String, List<StreamEntry>> streams = new ConcurrentHashMap<>();

    public void operation() {
        // You can use print statements as follows for debugging, they'll be visible when running tests.
        System.out.println("Logs from your program will appear here!");

        ServerSocket serverSocket = null;
        try {
            serverSocket = new ServerSocket(PORT);
            serverSocket.setReuseAddress(true);

            while (true) {
                final Socket client = serverSocket.accept();
                final InputStream clientInputStr = new BufferedInputStream(client.getInputStream());
                final OutputStream clientOutputStr = client.getOutputStream();
                final String uniqueClientId = UUID.randomUUID().toString();

                executor.submit(() -> {

                    // Each client socket is closed when its task ends (client disconnect or error).
                    try (client) {
                        String[] tokens;
                        while ((tokens = readCommand(clientInputStr)) != null) {
                            String responseMessages = null;
                            try {
                                if (tokens != null && tokens.length > 0) {
                                    String command = tokens[0].toUpperCase();
                                    responseMessages = switch (command) {
                                        case "PING" -> "+PONG\r\n";
                                        case "ECHO" -> "$" + utf8Length(tokens[1]) + "\r\n" + tokens[1] + "\r\n";
                                        case "SET" -> set(tokens);
                                        case "GET" -> get(tokens);
                                        case "RPUSH" -> rpush(tokens);
                                        case "LPUSH" -> lpush(tokens);
                                        case "LRANGE" -> lrange(tokens);
                                        case "LLEN" -> llen(tokens);
                                        case "LPOP" -> lpop(tokens);
                                        case "BLPOP" -> blpop(tokens);
                                        case "TYPE" -> type(tokens);
                                        case "XADD" -> xadd(tokens);
                                        case "XRANGE" -> xrange(tokens);
                                        default -> "-ERR unknown command\r\n";
                                    };
                                } else {
                                    responseMessages = "-ERR unknown command\r\n";
                                }
                            } catch (NumberFormatException | IndexOutOfBoundsException | NoSuchElementException e) {
                                responseMessages = "-ERR invalid arguments\r\n";
                            }
                            clientOutputStr.write(responseMessages.getBytes(StandardCharsets.UTF_8));

                        }
                    } catch (Exception e) {
                        System.out.println(e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
            }

        } catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        } finally {
            try {
                if (serverSocket != null) {
                    serverSocket.close();
                }
            } catch (IOException e) {
                System.out.println("IOException: " + e.getMessage());
            }
        }
    }

    private String xrange(String[] tokens) {
        if (tokens.length < 4) return "-ERR invalid command";
        String start= tokens[2];
        String end = tokens[3];
        String key = tokens[1];
        long startMs = start.contains("-") ? parseLong(start.split("-")[0]) : parseLong(start);
        long endMs = end.contains("-") ? parseLong(end.split("-")[0])  : parseLong(end);

        long startSeq = start.contains("-") ? parseLong(start.split("-")[1]) : 0;
        long endSeq = end.contains("-") ? parseLong(end.split("-")[1])  : Long.MAX_VALUE;

       List<StreamEntry> entries = streams.getOrDefault(key,null);
       if (entries== null || entries.isEmpty()) return "*-1\r\n";

       List<StreamEntry> filteredEntries = entries.stream().filter(e -> {
           StreamId elementId = e.id();
           if (elementId.ms() < startMs || elementId.ms() > endMs) return false;
           if (elementId.ms() == startMs && elementId.seq() < startSeq) return false;
           if (elementId.ms() == endMs && elementId.seq() > endSeq) return false;
           return true;
       }).collect(Collectors.toCollection(ArrayList::new));

       StringBuilder builder= new StringBuilder();
       builder.append("*").append(filteredEntries.size()).append("\r\n");

       for (StreamEntry entry : filteredEntries){
           builder.append("*2\r\n");
           builder.append("$")
                   .append(String.valueOf(entry.id()).length())
                   .append("\r\n")
                   .append(entry.id())
                   .append("\r\n");

          Map<String,String> entryVal =  entry.fields();

          builder.append("*").append(entryVal.size()*2).append("\r\n");
          for (Map.Entry<String,String> detailVal: entryVal.entrySet()){
              builder.append("$")
                      .append(detailVal.getKey().length())
                      .append("\r\n")
                      .append(detailVal.getKey())
                      .append("\r\n");
              builder.append("$")
                      .append(detailVal.getValue().length())
                      .append("\r\n")
                      .append(detailVal.getValue())
                      .append("\r\n");
           }
       }

        return builder.toString();
    }

    private static final String ERR_ZERO = "The ID specified in XADD must be greater than 0-0";
    private static final String ERR_SMALL = "The ID specified in XADD is equal or smaller than the target stream top item";
    private static final String ERR_ID = "Invalid stream ID specified as stream command argument";

    private String xadd(String[] tokens) {
        // XADD key id field value [field value ...]
        if (tokens.length < 5 || tokens.length % 2 == 0) {
            return "-ERR wrong number of arguments for 'xadd' command\r\n";
        }
        String key = tokens[1];
        String idSpec = tokens[2];

        Map<String, String> fields = new LinkedHashMap<>();
        for (int i = 3; i < tokens.length; i += 2) {
            fields.put(tokens[i], tokens[i + 1]);
        }

        StreamId[] added = new StreamId[1];
        try {
            // compute() is atomic per key; if it throws, no (empty) stream gets created.
            streams.compute(key, (k, entries) -> {
                List<StreamEntry> list = entries != null ? entries : new ArrayList<>();
                StreamId last = list.isEmpty() ? StreamId.ZERO : list.getLast().id();
                added[0] = resolveId(idSpec, last);
                list.add(new StreamEntry(added[0], fields));
                return list;
            });
        } catch (IllegalArgumentException e) {
            return "-ERR " + e.getMessage() + "\r\n";
        }
        String id = added[0].toString();
        return "$" + utf8Length(id) + "\r\n" + id + "\r\n";
    }


    private static StreamId resolveId(String spec, StreamId last) {
        StreamId id;
        if (spec.equals("*")) {
            long ms = Math.max(System.currentTimeMillis(), last.ms());
            id = new StreamId(ms, ms == last.ms() ? last.seq() + 1 : 0);
        } else {
            String[] parts = spec.split("-", 2);
            if (parts.length != 2) throw new IllegalArgumentException(ERR_ID);
            long ms = parseLong(parts[0]);
            if (parts[1].equals("*")) {
                if (ms < last.ms()) throw new IllegalArgumentException(ERR_SMALL);
                id = new StreamId(ms, ms == last.ms() ? last.seq() + 1 : 0);
            } else {
                id = new StreamId(ms, parseLong(parts[1]));
            }
        }
        if (id.compareTo(StreamId.ZERO) <= 0) throw new IllegalArgumentException(ERR_ZERO);
        if (id.compareTo(last) <= 0) throw new IllegalArgumentException(ERR_SMALL);
        return id;
    }

    private static long parseLong(String s) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ERR_ID);
        }
    }

    private String type(String[] tokens) {
        if (tokens.length < 2) return "-ERR invalid command\r\n";
        String key = tokens[1];
        if (stringStore.data().containsKey(key)) {
            return "+string\r\n";
        }

        if (streams.containsKey(key)) {
            return "+stream\r\n";
        }
        return "+none\r\n";
    }

    private String blpop(String[] tokens) throws InterruptedException {
        String val;
        lock.lock();
        try {
            double waitingTime = tokens.length == 3 ? Double.parseDouble(tokens[2]) : 0.0d;
            long nanos = (long) (waitingTime * 1_000_000_000L);
            List<String> list;
            while ((list = redisLists.data().get(tokens[1])) == null || list.isEmpty()) {
                if (nanos > 0) {
                    nanos = threadCondition.awaitNanos(nanos);
                    if (nanos <= 0) return "*-1\r\n";
                } else {
                    threadCondition.await();
                }
            }
            val = list.removeFirst();
        } finally {
            lock.unlock();
        }
        return generateBLPopResult(tokens[1], val);
    }

    private String lpop(String[] tokens) {
        if (!redisLists.containsKey(tokens[1])) {
            return "$-1\r\n";
        }
        int removeLength = tokens.length == 3 ? Integer.parseInt(tokens[2]) : 0;
        lock.lock();
        try {
            return redisLists.lPop(tokens[1], removeLength);
        } finally {
            lock.unlock();
        }
    }

    private String llen(String[] tokens) {
        if (!redisLists.containsKey(tokens[1])) {
            return ":0\r\n";
        }
        lock.lock();
        try {
            return redisLists.lLen(tokens[1]);
        } finally {
            lock.unlock();
        }
    }

    private String lrange(String[] tokens) {
        if (tokens.length < 4) return "-ERR invalid command\r\n";
        String listKey = tokens[1];
        if (!redisLists.containsKey(listKey)) {
            return "*0\r\n";
        }
        int start = Integer.parseInt(tokens[2]);
        int stop = Integer.parseInt(tokens[3]);
        lock.lock();
        try {
            return redisLists.lRange(listKey, start, stop);
        } finally {
            lock.unlock();
        }
    }

    private String lpush(String[] tokens) {
        if (tokens.length < 3) return "-ERR invalid command\r\n";
        String listKey = tokens[1];
        lock.lock();
        try {
            redisLists.lPush(listKey,
                    Arrays.asList(tokens).subList(2, tokens.length));
            threadCondition.signalAll();

        } finally {
            lock.unlock();
        }

        return ":" + redisLists.data().get(listKey).size() + "\r\n";
    }

    private String rpush(String[] tokens) {
        if (tokens.length < 3) return "-ERR invalid command\r\n";
        String listKey = tokens[1];
        lock.lock();
        try {
            redisLists.rPush(listKey,
                    Arrays.asList(tokens).subList(2, tokens.length));
            threadCondition.signalAll();

        } finally {
            lock.unlock();
        }

        return ":" + redisLists.data().get(listKey).size() + "\r\n";
    }

    private static String get(String[] tokens) {
        if (tokens.length < 2 || tokens[1] == null) return "-ERR unknown command\r\n";
        return stringStore.get(tokens[1]);
    }

    private static String set(String[] tokens) {
        if (tokens.length < 3) return "-ERR unknown command\r\n";
        Record record = stringStore;
        if (tokens.length == 5) {
            long expiredTime = Long.parseLong(tokens[4]);
            record.set(tokens[1], tokens[2], tokens[3], expiredTime);
        } else if (tokens.length == 3) {
            record.set(tokens[1], tokens[2]);
        } else {
            return "-ERR unknown command\r\n";
        }
        return "+OK\r\n";
    }

    private String generateBLPopResult(String tokens, String val) {
        StringBuilder builder = new StringBuilder();
        return builder.append("*2")
                .append("\r\n")
                .append("$")
                .append(utf8Length(tokens))
                .append("\r\n")
                .append(tokens).append("\r\n")
                .append("$").append(utf8Length(val)).append("\r\n")
                .append(val).append("\r\n").toString();
    }

    /**
     * RESP bulk-string lengths are counted in bytes, not Java chars.
     */
    private static int utf8Length(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * Reads exactly one command from the stream, however the bytes were split across read() calls
     * (partial, large or pipelined commands). Returns null when the client closed the connection.
     */
    private String[] readCommand(InputStream in) throws IOException {
        String line = readLine(in);
        while (line != null && line.isEmpty()) {
            line = readLine(in); // skip blank lines
        }
        if (line == null) return null;

        if (line.startsWith("*")) {
            int numElements = Integer.parseInt(line.substring(1));
            String[] tokens = new String[numElements];
            for (int i = 0; i < numElements; i++) {
                String header = readLine(in);
                if (header == null || !header.startsWith("$")) {
                    throw new IOException("Protocol error: expected bulk string");
                }
                int length = Integer.parseInt(header.substring(1));
                byte[] data = in.readNBytes(length);
                if (data.length < length || in.read() != '\r' || in.read() != '\n') {
                    throw new IOException("Protocol error: truncated bulk string");
                }
                tokens[i] = new String(data, StandardCharsets.UTF_8);
            }
            return tokens;
        }
        // inline command, e.g. "PING"
        return line.trim().split("\\s+");
    }

    /**
     * Reads up to the next \n and strips the trailing \r\n. Returns null at end of stream.
     */
    private String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                byte[] bytes = line.toByteArray();
                int end = bytes.length > 0 && bytes[bytes.length - 1] == '\r' ? bytes.length - 1 : bytes.length;
                return new String(bytes, 0, end, StandardCharsets.UTF_8);
            }
            line.write(b);
        }
        return line.size() == 0 ? null : line.toString(StandardCharsets.UTF_8);
    }
}
