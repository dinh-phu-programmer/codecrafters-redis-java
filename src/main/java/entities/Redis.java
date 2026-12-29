package entities;

import interfaces.Connection;

import java.io.*;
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
import java.util.stream.Collectors;

public class Redis {
    //    private static final Map<String, LISTS> clientLists = new HashMap<>();
    private static final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    //    private static final Map<String, LISTS>  listsMap = new HashMap<>();
    private static final LISTS redisLists = new LISTS("global", new ConcurrentHashMap<>());
    private static final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(5);
    private static final Record stringStore = new Record("global", new ConcurrentHashMap<>(), scheduler);
    private final int PORT;
    private final Lock lock = new ReentrantLock();
    private final Condition threadCondition = lock.newCondition();
    private final Map<String, List<StreamEntry>> streams = new ConcurrentHashMap<>();
    // Dedicated lock/condition for blocking XREAD. Kept apart from `lock`/`threadCondition` (used by
    // BLPOP) so list pushes don't wake stream readers and XADD doesn't wake list waiters.
    private final Lock streamLock = new ReentrantLock();
    private final Condition streamCondition = streamLock.newCondition();
    private static final String NULL_ARRAY = "*-1\r\n";
    // Commands that control the transaction itself. They must run immediately, even inside MULTI,
    // instead of being queued. Set.of gives O(1) lookup.
    private static final Set<String> TRANSACTION_CONTROL = Set.of("MULTI", "EXEC", "DISCARD", "WATCH");
    // Shared index of which connections watch which keys (optimistic locking for WATCH).
    private static final WatchRegistry watchRegistry = new WatchRegistry();
    // Commands that modify the key in tokens[1]; they dirty any connection watching that key.
    private static final Set<String> WRITE_COMMANDS = Set.of("SET", "INCR", "RPUSH", "LPUSH", "LPOP", "BLPOP", "XADD");
    // Replication facts for INFO (role master/slave). Injected from Main, which builds it from the
    // --replicaof flag. Immutable, so sharing it between connection threads is safe.
    private final ReplicationInfo replicationInfo;
    // Prefix of the PSYNC reply. Once a connection has been sent this, the RDB snapshot MUST follow
    // on the same connection, before any other reply.
    private static final String FULLRESYNC_PREFIX = "+FULLRESYNC";

    private final ReplicaRegistry registry = new ReplicaRegistry();

    public Redis(int port, ReplicationInfo replicationInfo) {
        PORT = port;
        this.replicationInfo = replicationInfo;
    }

    public void operation() {
        // You can use print statements as follows for debugging, they'll be visible when running tests.
        System.out.println("Logs from your program will appear here!");

        ServerSocket serverSocket = null;
        try {
            serverSocket = new ServerSocket(PORT);
            serverSocket.setReuseAddress(true);

            // A replica (started with --replicaof) must handshake with its master. Done on a virtual
            // thread AFTER our own socket is bound, so we keep serving clients while connecting
            // and a slow or down master can't delay startup.
            if (replicationInfo.role() == ReplicationInfo.Role.SLAVE) {
                executor.submit(new ReplicaHandshake(replicationInfo.masterHost(), replicationInfo.masterPort(), PORT));
            }

            while (true) {
                final Socket client = serverSocket.accept();
                final InputStream clientInputStr = new BufferedInputStream(client.getInputStream());
                final OutputStream clientOutputStr = client.getOutputStream();

                executor.submit(() -> {

                    // One session per connection: holds MULTI/EXEC/WATCH state; never shared between clients.
                    // Declared before the try so the finally block can clean up its watches.
                    final ClientSession session = new ClientSession();
                    // Each client socket is closed when its task ends (client disconnect or error).
                    Connection connection = null;
                    try (client) {
                        String[] tokens;
                        while ((tokens = readCommand(clientInputStr)) != null) {
                            String responseMessages = null;
                            if (tokens != null && tokens.length > 0) {
                                String command = tokens[0].toUpperCase();
                                if (session.isInTransaction() && !TRANSACTION_CONTROL.contains(command)) {
                                    // Inside MULTI: remember the command and acknowledge. Nothing is executed and the
                                    // database is not touched until EXEC.
                                    session.enqueue(tokens);
                                    responseMessages = "+QUEUED\r\n";
                                } else {
                                    responseMessages = dispatch(command, tokens, session);
                                }
                            } else {
                                responseMessages = "-ERR unknown command\r\n";
                            }
                            clientOutputStr.write(responseMessages.getBytes(StandardCharsets.UTF_8));
                            // Full resync is two steps: the +FULLRESYNC line above, then the RDB snapshot.
                            // The RDB is binary, so it is written as raw bytes rather than as a String.
                            // Checking the reply (not the command name) means a PSYNC that was queued
                            // inside MULTI (reply "+QUEUED") correctly gets no RDB.
                            if (responseMessages.startsWith(FULLRESYNC_PREFIX)) {
                                clientOutputStr.write(EmptyRdb.payload());

                                connection = new ReplicaConnection(clientOutputStr);
                                registry.register(connection);

                                connection.startStream();
                            }

                        }
                    } catch (Exception e) {
                        System.out.println(e.getMessage());
                        throw new RuntimeException(e);
                    } finally {
                        // Connection is gone: stop watching so dead sessions don't pile up in the registry.
                        watchRegistry.unwatchAll(session);
                        if (connection != null){
                            registry.unRegister(connection);
                        }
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

    /**
     * Entry point for running one command. For writes it flags watchers of the key both before
     * and after the change: touching only after would let an EXEC slip in between the write and
     * the touch, touching only before would let a WATCH slip in between the touch and the write.
     * Both touches are nearly free when nothing is watched. Non-writes go straight to route().
     */
    private String dispatch(String command, String[] tokens, ClientSession session) throws InterruptedException {
        if (tokens.length < 2 || !WRITE_COMMANDS.contains(command)) return route(command, tokens, session);
        watchRegistry.touch(tokens[1]);
        String reply;
        try {
            reply = route(command, tokens, session);
        } finally {
            watchRegistry.touch(tokens[1]);
        }

        this.registry.propagate(tokens);
        return reply;
    }

    /**
     * Routes one command to its handler. Shared by the connection loop and EXEC (DRY).
     * Also owns the argument-error handling, so a bad command gives a RESP error for itself only.
     */
    private String route(String command, String[] tokens, ClientSession session) throws InterruptedException {
        try {
            if (this.replicationInfo.role() == ReplicationInfo.Role.SLAVE){
                System.out.println("receive command from master: "+ command);
            }
            return switch (command) {
                case "PING" -> "+PONG\r\n";
                case "ECHO" -> "$" + utf8Length(tokens[1]) + "\r\n" + tokens[1] + "\r\n";
                case "SET" -> set(tokens);
                case "GET" -> get(tokens);
                case "INCR" -> incr(tokens);
                case "RPUSH" -> rpush(tokens);
                case "LPUSH" -> lpush(tokens);
                case "LRANGE" -> lrange(tokens);
                case "LLEN" -> llen(tokens);
                case "LPOP" -> lpop(tokens);
                case "BLPOP" -> blpop(tokens);
                case "TYPE" -> type(tokens);
                case "XADD" -> xadd(tokens);
                case "XRANGE" -> xrange(tokens);
                case "XREAD" -> xread(tokens);   // NEW: read entries with ID strictly greater than the given one
                case "MULTI" -> multi(tokens, session);   // begin a transaction
                case "EXEC" -> exec(tokens, session);     // run the queued transaction
                case "DISCARD" -> discard(tokens, session);   // abort the transaction
                case "WATCH" -> watch(tokens, session);   // start watching keys
                case "UNWATCH" -> unwatch(tokens, session);   // stop watching all keys
                case "INFO" -> info(tokens);   // server information, only the replication section for now
                case "REPLCONF" -> "+OK\r\n";
                case "PSYNC" -> "+FULLRESYNC " + this.replicationInfo.replicationId() + " 0\r\n";
                default -> "-ERR unknown command\r\n";
            };
        } catch (NumberFormatException | IndexOutOfBoundsException | NoSuchElementException e) {
            // Bad arguments become a RESP error for THIS command only. Inside EXEC this keeps
            // the remaining queued commands running instead of aborting the whole transaction.
            return "-ERR invalid arguments\r\n";
        }
    }

    /**
     * INFO [section] -> bulk string with "key:value" lines.
     * <p>
     * Only the replication section exists so far, so INFO with no argument (or "all"/"default"/
     * "everything") also returns just that section. Any other section name returns an empty bulk
     * string, which is what real Redis does for a section it doesn't know.
     * O(1): the text is pre-rendered in ReplicationInfo.
     */
    private String info(String[] tokens) {
        String section = tokens.length > 1 ? tokens[1] : "default";
        String body = switch (section.toLowerCase()) {
            case "replication", "default", "all", "everything" -> replicationInfo.render();
            default -> "";
        };
        // Bulk string length is in bytes, so reuse utf8Length like the other handlers.
        return "$" + utf8Length(body) + "\r\n" + body + "\r\n";
    }

    private String xrange(String[] tokens) {
        if (tokens.length < 4) return "-ERR wrong number of arguments for 'xrange' command\r\n";

        StreamId start;
        StreamId end;
        try {
            start = parseRangeId(tokens[2], true);
            end = parseRangeId(tokens[3], false);
        } catch (IllegalArgumentException e) {
            return "-ERR " + e.getMessage() + "\r\n";
        }

        List<StreamEntry> entries = streams.get(tokens[1]);
        if (entries == null) return "*0\r\n";

        List<StreamEntry> matched;
        synchronized (entries) { // xadd locks on the same list
            matched = entries.stream()
                    .filter(e -> e.id().compareTo(start) >= 0 && e.id().compareTo(end) <= 0)
                    .toList();
        }

        StringBuilder out = new StringBuilder("*").append(matched.size()).append("\r\n");
        matched.forEach(e -> appendEntry(out, e));
        return out.toString();
    }

    /**
     * XREAD [BLOCK milliseconds] STREAMS key [key ...] id [id ...]
     * <p>
     * Without BLOCK: returns immediately (data or null array).
     * With BLOCK ms>0: waits up to ms for an entry newer than the given ID, else null array.
     * With BLOCK 0:    waits indefinitely, as real Redis does.
     * ID "$": only entries added after the command was received (resolved once, up front).
     */
    private String xread(String[] tokens) throws InterruptedException {
        long blockMillis = -1;      // -1 means "not blocking"
        int streamsIdx = 1;         // index where the STREAMS keyword is expected
        if (tokens.length > 2 && tokens[1].equalsIgnoreCase("BLOCK")) {
            blockMillis = Long.parseLong(tokens[2]);   // NumberFormatException -> "-ERR invalid arguments" upstream
            if (blockMillis < 0) return "-ERR timeout is negative\r\n";
            streamsIdx = 3;         // STREAMS moves behind "BLOCK <ms>"
        }

        // Everything after STREAMS is N keys followed by N ids, so the count must be even and >= 2.
        int argCount = tokens.length - streamsIdx - 1;
        if (argCount < 2 || argCount % 2 != 0 || !tokens[streamsIdx].equalsIgnoreCase("STREAMS")) {
            return "-ERR wrong number of arguments for 'xread' command\r\n";
        }

        // Parse keys and exclusive start IDs once, up front, so retries in the wait loop don't re-parse.
        int streamCount = argCount / 2;
        String[] keys = new String[streamCount];
        StreamId[] afters = new StreamId[streamCount];
        for (int i = 0; i < streamCount; i++) {
            keys[i] = tokens[streamsIdx + 1 + i];
            String idSpec = tokens[streamsIdx + 1 + streamCount + i];
            try {
                // "$" = "only entries added after this command". Resolve it ONCE here to the stream's
                // current last ID; the wait loop then treats it as a normal exclusive lower bound.
                // Re-resolving on each wakeup would move the cursor and could skip new entries.
                afters[i] = idSpec.equals("$")
                        ? lastIdOf(keys[i])
                        : parseRangeId(idSpec, true);   // reuse XRANGE parser: "5" -> 5-0, "5-3" -> 5-3
            } catch (IllegalArgumentException e) {
                return "-ERR " + e.getMessage() + "\r\n";
            }
        }

        // Fast path: no BLOCK -> single non-waiting read.
        if (blockMillis < 0) {
            String reply = readStreams(keys, afters);
            return reply != null ? reply : NULL_ARRAY;
        }

        long nanos = TimeUnit.MILLISECONDS.toNanos(blockMillis);
        streamLock.lock();
        try {
            String reply;
            // Re-check after every wakeup: handles spurious wakeups and entries added to *other* streams.
            while ((reply = readStreams(keys, afters)) == null) {
                if (blockMillis == 0) {
                    streamCondition.await();                   // BLOCK 0: wait forever
                } else {
                    if (nanos <= 0) return NULL_ARRAY;         // timed out with nothing new
                    nanos = streamCondition.awaitNanos(nanos); // returns the remaining time
                }
            }
            return reply;
        } finally {
            streamLock.unlock();
        }
    }

    /**
     * Builds the XREAD reply for the given key/exclusive-ID pairs, or returns null if no stream has
     * newer entries. Pure read, never waits.
     */
    private String readStreams(String[] keys, StreamId[] afters) {
        StringBuilder body = new StringBuilder();
        int streamsWithData = 0;
        for (int i = 0; i < keys.length; i++) {
            List<StreamEntry> entries = streams.get(keys[i]);
            if (entries == null) continue;                 // unknown stream: skip
            List<StreamEntry> matched = entriesAfter(entries, afters[i]);
            if (matched.isEmpty()) continue;               // nothing newer: omit from reply

            streamsWithData++;
            body.append("*2\r\n");                         // [key, entries]
            appendBulk(body, keys[i]);
            body.append("*").append(matched.size()).append("\r\n");
            matched.forEach(e -> appendEntry(body, e));    // reuse XRANGE's entry encoder (DRY)
        }
        return streamsWithData == 0 ? null : "*" + streamsWithData + "\r\n" + body;
    }

    /**
     * Highest ID currently in the stream, or 0-0 if the stream doesn't exist or is empty (so any
     * later XADD, which must be > 0-0, counts as "new"). O(1): entries are kept in increasing ID
     * order, so the last element is the maximum. Locks the same monitor as XADD/XRANGE so we never
     * observe a half-appended list.
     */
    private StreamId lastIdOf(String key) {
        List<StreamEntry> entries = streams.get(key);
        if (entries == null) return StreamId.ZERO;
        synchronized (entries) {
            return entries.isEmpty() ? StreamId.ZERO : entries.getLast().id();
        }
    }

    /**
     * Returns a snapshot of all entries whose ID is strictly greater than {@code after}.
     * <p>
     * Entries are stored in strictly increasing ID order (XADD enforces it), so we binary search for
     * the first entry with id > after: O(log n) instead of scanning the whole stream. The lock is
     * the same monitor XADD uses; we only hold it long enough to copy the matching tail, so
     * response serialization happens outside the lock.
     */
    private static List<StreamEntry> entriesAfter(List<StreamEntry> entries, StreamId after) {
        synchronized (entries) {
            int lo = 0, hi = entries.size();           // search window [lo, hi)
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;             // unsigned shift avoids int overflow
                if (entries.get(mid).id().compareTo(after) <= 0) {
                    lo = mid + 1;                      // mid is too small/equal -> exclusive, look right
                } else {
                    hi = mid;                          // mid qualifies, but maybe an earlier one does too
                }
            }
            // lo == index of first entry with id > after (or size() if none)
            return new ArrayList<>(entries.subList(lo, entries.size()));
        }
    }

    /**
     * "-" / "+" are the stream's min/max; a missing seq defaults to 0 (start) or MAX (end).
     */
    private static StreamId parseRangeId(String spec, boolean isStart) {
        if (spec.equals("-")) return StreamId.ZERO;
        if (spec.equals("+")) return new StreamId(Long.MAX_VALUE, Long.MAX_VALUE);
        String[] parts = spec.split("-", 2);
        long ms = parseLong(parts[0]);
        long seq = parts.length == 2 ? parseLong(parts[1]) : (isStart ? 0 : Long.MAX_VALUE);
        return new StreamId(ms, seq);
    }

    private static void appendEntry(StringBuilder out, StreamEntry entry) {
        out.append("*2\r\n");
        appendBulk(out, entry.id().toString());
        out.append("*").append(entry.fields().size() * 2).append("\r\n");
        entry.fields().forEach((k, v) -> {
            appendBulk(out, k);
            appendBulk(out, v);
        });
    }

    private static void appendBulk(StringBuilder out, String s) {
        out.append("$").append(utf8Length(s)).append("\r\n").append(s).append("\r\n");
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
                synchronized (list) { // xrange reads under the same lock
                    StreamId last = list.isEmpty() ? StreamId.ZERO : list.getLast().id();
                    added[0] = resolveId(idSpec, last);
                    list.add(new StreamEntry(added[0], fields));
                }
                return list;
            });
        } catch (IllegalArgumentException e) {
            return "-ERR " + e.getMessage() + "\r\n";
        }
        // Entry is now visible in `streams`. Wake every blocked XREAD so it can re-check its streams.
        // Signalling under streamLock guarantees a reader is either before its check (will see the
        // entry) or already waiting (will be woken), so no wakeup is ever lost.
        streamLock.lock();
        try {
            streamCondition.signalAll();
        } finally {
            streamLock.unlock();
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

    /**
     * INCR key -> RESP integer with the new value, or a Redis-style error.
     */
    private static String incr(String[] tokens) {
        if (tokens.length != 2) return "-ERR wrong number of arguments for 'incr' command\r\n";
        try {
            return ":" + stringStore.incr(tokens[1]) + "\r\n";
        } catch (NumberFormatException e) {
            // Handled here so the client gets the exact Redis message, not the generic "invalid arguments".
            return "-ERR value is not an integer or out of range\r\n";
        } catch (ArithmeticException e) {
            return "-ERR increment or decrement would overflow\r\n";
        }
    }

    /**
     * MULTI -> "+OK" and flags this connection as inside a transaction.
     * A second MULTI inside a transaction is an error in real Redis, and the transaction stays open.
     * O(1), no locks: the session is confined to this connection's thread.
     */
    private static String multi(String[] tokens, ClientSession session) {
        if (tokens.length != 1) return "-ERR wrong number of arguments for 'multi' command\r\n";
        if (session.isInTransaction()) return "-ERR MULTI calls can not be nested\r\n";
        session.beginTransaction();
        return "+OK\r\n";
    }

    /**
     * EXEC -> runs every queued command in order and returns their replies as one RESP array.
     * Empty transaction -> "*0". No MULTI -> error.
     * If a watched key was modified since WATCH, nothing runs and the reply is the null array "*-1".
     * Watch state is cleared either way.
     * <p>
     * The transaction is closed BEFORE running, so a repeated EXEC reports "EXEC without MULTI"
     * and the replay cannot re-queue anything. Each reply is already a full RESP value, so the
     * array is just "*N" + the concatenated replies, built in one StringBuilder.
     * <p>
     * Note: the commands run one by one without a global lock, so another connection can
     * interleave between two of them. Real Redis runs a transaction atomically.
     */
    private String exec(String[] tokens, ClientSession session) throws InterruptedException {
        if (tokens.length != 1) return "-ERR wrong number of arguments for 'exec' command\r\n";
        if (!session.isInTransaction()) return "-ERR EXEC without MULTI\r\n";

        List<String[]> queued = session.drainQueuedCommands();
        boolean aborted = session.isDirty();      // a watched key was touched since WATCH
        session.endTransaction();
        watchRegistry.unwatchAll(session);        // always clear watch state, aborted or not
        if (aborted) return NULL_ARRAY;           // "*-1\r\n": queued commands are dropped, never run

        StringBuilder out = new StringBuilder("*").append(queued.size()).append("\r\n");
        for (String[] queuedTokens : queued) {
            out.append(dispatch(queuedTokens[0].toUpperCase(), queuedTokens, session));
        }
        return out.toString();
    }

    /**
     * DISCARD -> aborts the transaction: drops every queued command and returns "+OK".
     * Outside a transaction it is an error, like EXEC. endTransaction() already clears the flag
     * and releases the queue, so no session changes are needed. O(1), no locks (the session is
     * confined to this connection's thread). The discarded commands never ran, so the
     * database is untouched. Also drops this connection's WATCHes, as real Redis does.
     */
    private static String discard(String[] tokens, ClientSession session) {
        if (tokens.length != 1) return "-ERR wrong number of arguments for 'discard' command\r\n";
        if (!session.isInTransaction()) return "-ERR DISCARD without MULTI\r\n";
        session.endTransaction();
        watchRegistry.unwatchAll(session);
        return "+OK\r\n";
    }

    /**
     * WATCH key [key ...] -> "+OK".
     * <p>
     * Must be called BEFORE MULTI: real Redis rejects it inside a transaction instead of queueing
     * it, which is why WATCH is in TRANSACTION_CONTROL (the connection loop runs it immediately).
     * <p>
     * Each key is recorded in the shared WatchRegistry; a later write to it by anyone marks this
     * session dirty and EXEC then aborts. Cost is O(number of keys).
     */
    private static String watch(String[] tokens, ClientSession session) {
        if (tokens.length < 2) return "-ERR wrong number of arguments for 'watch' command\r\n";
        if (session.isInTransaction()) return "-ERR WATCH inside MULTI is not allowed\r\n";
        for (int i = 1; i < tokens.length; i++) watchRegistry.watch(session, tokens[i]);
        return "+OK\r\n";
    }

    /**
     * UNWATCH -> "+OK". Stops watching every key and clears the dirty flag, so a later EXEC is
     * not aborted by earlier modifications. Always succeeds, even if nothing was watched.
     * <p>
     * Deliberately NOT in TRANSACTION_CONTROL: like real Redis, UNWATCH inside MULTI is queued
     * and runs at EXEC. Reuses WatchRegistry.unwatchAll (DRY), the same cleanup as EXEC/DISCARD.
     * Cost is O(watched keys) and needs no extra locking.
     */
    private static String unwatch(String[] tokens, ClientSession session) {
        if (tokens.length != 1) return "-ERR wrong number of arguments for 'unwatch' command\r\n";
        watchRegistry.unwatchAll(session);
        return "+OK\r\n";
    }

    private static String set(String[] tokens) {
        if (tokens.length < 3) return "-ERR unknown command\r\n";
        Record record = stringStore;
        if (tokens.length == 5) {
            long expiredTime = parseLong(tokens[4]);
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
