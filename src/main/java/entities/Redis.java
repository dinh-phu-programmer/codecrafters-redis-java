package entities;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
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
    private static final ExecutorService executor = Executors.newFixedThreadPool(10);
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
        Socket clientSocket = null;
        try {
            serverSocket = new ServerSocket(PORT);
            serverSocket.setReuseAddress(true);

            while (true) {
                clientSocket = serverSocket.accept();
                final InputStream clientInputStr = clientSocket.getInputStream();
                final OutputStream clientOutputStr = clientSocket.getOutputStream();
                final String uniqueClientId = UUID.randomUUID().toString();

                executor.submit(() -> {

                    byte[] buffer = new byte[1024];
                    int bytesRead;
                    try {
                        String clientInput = null;
                        while ((bytesRead = clientInputStr.read(buffer)) != -1) {
                            clientInput = new String(buffer, 0, bytesRead);
                            String[] tokens = parseRESP(clientInput);
                            String responseMessages = null;
                            if (tokens != null && tokens.length > 0) {
                                String command = tokens[0].toUpperCase();
                                responseMessages = switch (command) {
                                    case "PING" -> "+PONG\r\n";
                                    case "ECHO" -> "$" + tokens[1].length() + "\r\n" + tokens[1] + "\r\n";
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
                                            List<String> list;
                                            while ((list = redisLists.data().get(tokens[1])) == null || list.isEmpty()) {
                                                double waitingTime = 0.0d;
                                                if (tokens.length == 3){
                                                    waitingTime= Float.parseFloat(tokens[2]);
                                                }
                                                if (waitingTime != 0){
                                                    long waitingTimeInMls = 0;
                                                    double fraction= waitingTime - (int) waitingTime;
                                                    waitingTimeInMls= ((int)waitingTime) * 1000 + (int)(fraction*1000);
                                                    System.out.println("waiting time: "+ waitingTimeInMls);
                                                    boolean isAwake = threadCondition.await(waitingTimeInMls,TimeUnit.MILLISECONDS);
                                                    if (!isAwake){
                                                        yield "*-1\r\n";
                                                    }
                                                }else{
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
                            clientOutputStr.write(responseMessages.getBytes());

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
                if (clientSocket != null) {
                    clientSocket.close();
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
                .append(tokens.length())
                .append("\r\n")
                .append(tokens).append("\r\n")
                .append("$").append(val.length()).append("\r\n")
                .append(val).append("\r\n").toString();
    }

    private String[] parseRESP(String input) {
        if (input.startsWith("*")) {
            String[] lines = input.split("\r\n");
            int numElements = Integer.parseInt(lines[0].substring(1));
            String[] tokens = new String[numElements];
            for (int i = 0; i < numElements; i++) {
                tokens[i] = lines[i * 2 + 2].replace("\n", "");
            }
            return tokens;
        } else {
            String[] tokens = input.split(" ");
            for (int i = 0; i < tokens.length; i++) {
                tokens[i] = tokens[i].trim();
            }

            return tokens;
        }
    }
}
