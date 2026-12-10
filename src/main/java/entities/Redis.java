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
import java.util.regex.Pattern;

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
    private final Map<String, List<Map<String, String>>> STREAMS = new HashMap<>();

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

    private String xadd(String[] tokens) {
        try {
            if (tokens.length < 5

            ) return "-ERR invalid command\r\n";

            String id = tokens[1];
            String idVal = tokens[2];
            if (!checkValidId(idVal)) {
                return "-ERR invalid id\r\n";
            }
            // validate idVal
            List<Map<String, String>> streams = STREAMS.getOrDefault(id, new ArrayList<>());
            Map<String, String> record = new HashMap<>();
            String lastIdVal = null;
            if (!streams.isEmpty()) {
                lastIdVal = streams.getLast().get("id");
            }
            if (lastIdVal != null) {
                String errMess = checkValidId(idVal, lastIdVal);
                if (errMess != null) return errMess;
            }

            String secondCurrentEntry = idVal.split("-")[1];
            String firstCurrentEntry = idVal.split("-")[0];

            if (secondCurrentEntry.equalsIgnoreCase("*")) {
                if (lastIdVal != null) {
                    int firstLastEntry = Integer.parseInt(lastIdVal.split("-")[0]);
                    int secondLastEntry = Integer.parseInt(lastIdVal.split("-")[1]);

                    String newFirstEntry;
                    String newSecondEntry;

                    if (firstCurrentEntry.equalsIgnoreCase(lastIdVal.split("-")[0]) ){
                        if (secondLastEntry < 9){
                            int newVal = Integer.parseInt((String.valueOf(firstLastEntry)  + String.valueOf(secondLastEntry)) )   + 1;
                            if (newVal < 10) {
                                newFirstEntry = String.valueOf(firstLastEntry) ;
                                newSecondEntry= String.valueOf(newVal) ;
                            } else {
                                newFirstEntry = String.valueOf(newVal).substring(0, String.valueOf(newVal).length() - 1);
                                newSecondEntry = String.valueOf(newVal).substring(String.valueOf(newVal).length() - 1);
                            }
                        }else{
                            newFirstEntry= firstCurrentEntry;
                            newSecondEntry= String.valueOf(secondLastEntry+1);
                        }

                    }else{
                        newFirstEntry = firstCurrentEntry;
                        newSecondEntry = "0";
                    }
                    idVal = newFirstEntry + "-" + newSecondEntry;
                } else {
                    idVal = firstCurrentEntry + "-" + (firstCurrentEntry.equalsIgnoreCase("0") ? "1" : "0");
                }

            }

            record.put("id", idVal);
            int idx = 3;
            while (idx < tokens.length) {
                String key = tokens[idx++];
                String val = tokens[idx];
                record.put(key, val);
                idx++;
            }
            streams.add(record);
            STREAMS.put(id, streams);
            return "$" + idVal.length() + "\r\n" + idVal + "\r\n";

        } catch (Exception e) {
            return "-ERR " + e.getMessage() + "\r\n";
        }
    }

    private String checkValidId(String idVal, String lastIdVal) {
        String currentFirstEntry = idVal.split("-")[0];
        String currentSecondEntry = idVal.split("-")[1];

        String lastFirstEntry = lastIdVal.split("-")[0];
        String lastSecondEntry = lastIdVal.split("-")[1];
        if (currentSecondEntry.equalsIgnoreCase("*")) return null;
        if (Integer.parseInt(currentSecondEntry) == 0) {
            if (Integer.parseInt(currentSecondEntry) <= 0)
                return "-ERR The ID specified in XADD must be greater than 0-0\r\n";
        }
        int compareEntry = Long.compareUnsigned(Long.parseLong(currentFirstEntry),
                Long.parseLong(lastFirstEntry));
        if (compareEntry < 0) {
            return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        } else if (compareEntry == 0) {

            if (Integer.parseInt(currentSecondEntry) > Integer.parseInt(lastSecondEntry)) return null;
            return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        }

        return null;
    }

    private boolean checkValidId(String idVal) {
        String[] tokens = idVal.split("-");
        String firstToken = tokens[0];
        String secondToken = tokens[1];
        try {
            Long.parseLong(firstToken);
            Pattern pattern = Pattern.compile("^[a-zA-Z0-9*]+$");
            if (!pattern.matcher(secondToken).matches()) {
                throw new RuntimeException("In Valid Stream Id");
            }
            return true;
        } catch (Exception e) {
            return false;
        }

    }

    private String type(String[] tokens) {
        if (tokens.length < 2) return "-ERR invalid command\r\n";
        String key = tokens[1];
        if (stringStore.data().containsKey(key)) {
            return "+string\r\n";
        }

        if (STREAMS.containsKey(key)) {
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
