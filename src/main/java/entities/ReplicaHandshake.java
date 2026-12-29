package entities;

import interfaces.CommandProcessor;
import protocol.RespCodec;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Objects;

/**
 * Replica side of the replication link: connects to the master, performs the handshake,
 * consumes the initial RDB snapshot, and then continuously applies propagated write commands.
 *
 * Lifecycle on the single TCP connection to the master:
 *   1. PING                     -> expects +PONG
 *   2. REPLCONF listening-port  -> expects +OK
 *   3. REPLCONF capa psync2     -> expects +OK
 *   4. PSYNC ? -1               -> expects +FULLRESYNC <replid> <offset>
 *   5. RDB snapshot             -> $<len>\r\n<raw binary bytes> (no trailing \r\n)
 *   6. Propagated commands      -> RESP arrays applied locally with NO reply sent back to master
 *
 * Single responsibility: owns the master TCP connection and protocol loop, delegating command
 * execution to a CommandProcessor so this class remains independent of Redis internals.
 */
public final class ReplicaHandshake implements Runnable {

    // Fail fast if the master isn't reachable instead of hanging a thread forever.
    private static final int CONNECT_TIMEOUT_MS = 5_000;

    private final String masterHost;
    private final int masterPort;
    // The port THIS replica listens on, advertised via "REPLCONF listening-port".
    private final int listeningPort;
    // Callback that applies each propagated command to the replica's local state.
    private final CommandProcessor commandProcessor;
    // Kept visible while the replication stream is active.
    private volatile Socket masterConnection;

    public ReplicaHandshake(String masterHost, int masterPort, int listeningPort,
                            CommandProcessor commandProcessor) {
        this.masterHost = masterHost;
        this.masterPort = masterPort;
        this.listeningPort = listeningPort;
        this.commandProcessor = Objects.requireNonNull(commandProcessor, "commandProcessor must not be null");
    }

    @Override
    public void run() {
        // try-with-resources ensures the socket is always closed when the stream ends or fails.
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(masterHost, masterPort), CONNECT_TIMEOUT_MS);
            OutputStream out = socket.getOutputStream();
            // Use a single raw BufferedInputStream for the entire connection lifetime.
            // Never wrap in BufferedReader: it pre-buffers characters and corrupts binary RDB bytes.
            BufferedInputStream in = new BufferedInputStream(socket.getInputStream());

            // Step 1: PING -> +PONG
            sendAndExpect(out, in, "+PONG", "PING");
            // Step 2a: REPLCONF listening-port <port> -> +OK
            sendAndExpect(out, in, "+OK", "REPLCONF", "listening-port", String.valueOf(listeningPort));
            // Step 2b: REPLCONF capa psync2 -> +OK
            sendAndExpect(out, in, "+OK", "REPLCONF", "capa", "psync2");
            // Step 3: PSYNC ? -1 -> +FULLRESYNC <replid> <offset>
            sendAndExpect(out, in, "+FULLRESYNC", "PSYNC", "?", "-1");

            // Step 4: Drain the RDB snapshot ($<len>\r\n<bytes>) before reading propagated commands.
            RespCodec.skipRdbSnapshot(in);
            masterConnection = socket;

            // Step 5: Continuously read and apply propagated commands from the master.
            // Multiple commands may arrive in one TCP segment; BufferedInputStream + RespCodec
            // parse them sequentially without losing framing. Responses are NOT sent back to master.
            String[] tokens;
            while ((tokens = RespCodec.readCommand(in)) != null) {
                if (tokens.length == 0) continue;
                commandProcessor.process(tokens);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Replication stream interrupted");
        } catch (IOException e) {
            System.out.println("Replication connection failed: " + e.getMessage());
        } finally {
            masterConnection = null;
        }
    }

    /**
     * Sends one handshake command and blocks until the master replies with a matching single-line
     * simple string prefix. Uses RespCodec.readLine on the raw BufferedInputStream so no bytes
     * belonging to the subsequent RDB payload are decoded as characters.
     */
    private static void sendAndExpect(OutputStream out, InputStream in,
                                      String expectedPrefix, String... command) throws IOException {
        out.write(RespCodec.encodeArray(command));
        System.out.println("sending " + command[0] + " command to master");
        out.flush();
        String reply = RespCodec.readLine(in);
        System.out.println("reply from master: " + reply);
        if (reply == null || !reply.startsWith(expectedPrefix)) {
            throw new IOException("Unexpected reply to " + command[0] + " from master: " + reply);
        }
    }
}
