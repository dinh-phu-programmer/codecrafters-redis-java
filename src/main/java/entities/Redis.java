package entities;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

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
                                    case "SET" -> {
                                        if (tokens.length < 3) yield "-ERR unknown command\r\n";
                                        Record record = stringStore;
                                        if (tokens.length == 5) {
                                            long expiredTime = Long.parseLong(tokens[4]);
                                            record.set(tokens[1], tokens[2], tokens[3], expiredTime);
                                        } else if (tokens.length == 3) {
                                            record.set(tokens[1], tokens[2]);
                                        } else {
                                            yield "-ERR unknown command\r\n";
                                        }
                                        yield "+OK\r\n";
                                    }
                                    case "GET" -> {
                                        if (tokens.length < 2 || tokens[1] == null) yield "-ERR unknown command\r\n";
                                        yield stringStore.get(tokens[1]);
                                    }
                                    case "RPUSH" -> {
                                        if (tokens.length < 3) yield "-ERR invalid command\r\n";
                                        String listKey = tokens[1];
                                        lock.lock();
                                        try {
//                                        LISTS lists = getLISTS(uniqueClientId);
                                            redisLists.rPush(listKey,
                                                    Arrays.asList(tokens).subList(2, tokens.length));
                                            threadCondition.signalAll();

                                        } finally {
                                            lock.unlock();
                                        }

                                        yield ":" + redisLists.data().get(listKey).size() + "\r\n";
                                    }
                                    case "LPUSH" -> {
                                        if (tokens.length < 3) yield "-ERR invalid command\r\n";
                                        String listKey = tokens[1];
                                        lock.lock();
                                        try {
//                                        LISTS lists = getLISTS(uniqueClientId);
                                            redisLists.lPush(listKey,
                                                    Arrays.asList(tokens).subList(2, tokens.length));
                                            threadCondition.signalAll();

                                        } finally {
                                            lock.unlock();
                                        }
//                                        LISTS redisLists = getLISTS(uniqueClientId);

                                        yield ":" + redisLists.data().get(listKey).size() + "\r\n";
                                    }
                                    case "LRANGE" -> {
                                        if (tokens.length < 4) yield "-ERR invalid command\r\n";
                                        String listKey = tokens[1];
                                        if (!redisLists.containsKey(listKey)) {
                                            yield "*0\r\n";
                                        }
                                        int start = Integer.parseInt(tokens[2]);
                                        int stop = Integer.parseInt(tokens[3]);
                                        lock.lock();
                                        try {
                                            yield redisLists.lRange(listKey, start, stop);
                                        } finally {
                                            lock.unlock();
                                        }
                                    }
                                    case "LLEN" -> {
                                        if (!redisLists.containsKey(tokens[1])) {
                                            yield ":0\r\n";
                                        }
                                        lock.lock();
                                        try {
                                            yield redisLists.lLen(tokens[1]);
                                        } finally {
                                            lock.unlock();
                                        }
                                    }
                                    case "LPOP" -> {
                                        if (!redisLists.containsKey(tokens[1])) {
                                            yield "$-1\r\n";
                                        }
                                        int removeLength = tokens.length == 3 ? Integer.parseInt(tokens[2]) : 0;
                                        lock.lock();
                                        try {
                                            yield redisLists.lPop(tokens[1], removeLength);
                                        } finally {
                                            lock.unlock();
                                        }
                                    }
                                    case "BLPOP" -> {
                                        String val;
                                        lock.lock();
                                        try {
                                            double waitingTime = tokens.length == 3 ? Double.parseDouble(tokens[2]) : 0.0d;
                                            long nanos = (long) (waitingTime * 1_000_000_000L);
                                            List<String> list;
                                            while ((list = redisLists.data().get(tokens[1])) == null || list.isEmpty()) {
                                                if (nanos > 0) {
                                                    nanos = threadCondition.awaitNanos(nanos);
                                                    if (nanos <= 0) yield "*-1\r\n";
                                                } else {
                                                    threadCondition.await();
                                                }
                                            }
                                            val = list.removeFirst();
                                        } finally {
                                            lock.unlock();
                                        }
                                        yield generateBLPopResult(tokens[1], val);
                                    }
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

//    private LISTS getLISTS(String uniqueClientId) {
//        LISTS lists;
//        if (!clientLists.containsKey(uniqueClientId)) {
//            lists = new LISTS(uniqueClientId, new HashMap<>());
//            clientLists.put(uniqueClientId, lists);
//        } else {
//            lists = clientLists.get(uniqueClientId);
//        }
//        return lists;
//    }

//    private LISTS getLISTS(String listKey) {
//        LISTS lists;
//        if (!listsMap.containsKey(listKey)) {
//            lists = new LISTS(listKey, new HashMap<>());
//            listsMap.put(listKey, lists);
//        } else {
//            lists = listsMap.get(listKey);
//        }
//        return lists;
//    }

    private String generateBLPopResult(String tokens,String val){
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

    /** RESP bulk-string lengths are counted in bytes, not Java chars. */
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

    /** Reads up to the next \n and strips the trailing \r\n. Returns null at end of stream. */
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
