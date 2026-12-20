package entities;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * Replica side of the replication handshake: connects to the master and talks to it.
 *
 * Handshake steps (one per stage):
 *   1. PING                  <- implemented here
 *   2. REPLCONF x2           <- implemented here (listening-port, capa psync2)
 *   3. PSYNC                 <- implemented here (PSYNC ? -1)
 *
 * Single responsibility: only the conversation with the master. Redis.java just decides WHEN to
 * start it (when the server is a replica) and runs it on a background thread, so a slow or
 * unreachable master never blocks the replica from serving its own clients.
 */
public final class ReplicaHandshake implements Runnable {

    // Fail fast if the master isn't reachable instead of hanging a thread forever.
    private static final int CONNECT_TIMEOUT_MS = 5_000;

    private final String masterHost;
    private final int masterPort;
    // The port THIS replica listens on. Sent via "REPLCONF listening-port" so the master can
    // log/monitor it. It is not used for replication itself.
    private final int listeningPort;
    // Kept open after the handshake: later stages continue on this same connection (REPLCONF,
    // PSYNC and then the stream of propagated commands). volatile = safely visible to other threads.
    private volatile Socket masterConnection;

    public ReplicaHandshake(String masterHost, int masterPort, int listeningPort) {
        this.masterHost = masterHost;
        this.masterPort = masterPort;
        this.listeningPort = listeningPort;
    }

    @Override
    public void run() {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(masterHost, masterPort), CONNECT_TIMEOUT_MS);
            OutputStream out = socket.getOutputStream();
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));

            // Step 1: PING, sent as a RESP array (*1\r\n$4\r\nPING\r\n). The master answers +PONG.
            sendAndExpect(out, in, "+PONG", "PING");
            // Step 2a: tell the master which port we listen on. The master answers +OK.
            sendAndExpect(out, in, "+OK", "REPLCONF", "listening-port", String.valueOf(listeningPort));
            // Step 2b: announce our capabilities (psync2 hardcoded for now). The master answers +OK.
            sendAndExpect(out, in, "+OK", "REPLCONF", "capa", "psync2");
            // Step 3: ask for a full sync. "?" = we don't know the master's replication ID yet,
            // "-1" = we have no data/offset yet. The master answers "+FULLRESYNC <replid> 0".
            // The reply is only logged for now; a later stage will parse the ID/offset and
            // read the RDB file that follows.
            sendAndExpect(out, in, "+FULLRESYNC", "PSYNC", "?", "-1");

            masterConnection = socket; // success: the replica now receives the master's RDB + commands
        } catch (IOException e) {
            // submit() would swallow the exception silently, so log it here, then free the socket.
            System.out.println("Replication handshake failed: " + e.getMessage());
            try {
                socket.close();
            } catch (IOException ignored) {
                // nothing more to do
            }
        }
    }

    /**
     * Sends one command and blocks until the master replies, then checks the reply line.
     * The handshake is strictly request/response: the next command must not be sent before
     * the previous reply arrives, so every step goes through this one method (DRY).
     * Replies in this phase are all simple strings (one line), so readLine() is enough.
     * The check is a PREFIX match because PSYNC's reply carries variable data
     * ("+FULLRESYNC <replid> <offset>"); for PING/REPLCONF the prefix is the whole reply
     * ("+PONG", "+OK"), so the one helper still serves every step (DRY).
     */
    private static void sendAndExpect(OutputStream out, BufferedReader in,
                                      String expectedPrefix, String... command) throws IOException {
        out.write(encodeCommand(command));
        System.out.println("sending " + command[0] + " command to master");
        out.flush();
        String reply = in.readLine();
        System.out.println("reply from master: " + reply);
        if (reply == null || !reply.startsWith(expectedPrefix)) { // null = master closed the connection
            throw new IOException("Unexpected reply to " + command[0] + " from master: " + reply);
        }
    }

    /**
     * Encodes a command as a RESP array of bulk strings: "*<count>\r\n" then, per part,
     * "$<byte length>\r\n<part>\r\n". Lengths are in UTF-8 bytes, not Java chars.
     * Shared by every handshake step (PING now, REPLCONF/PSYNC later), so it is written once (DRY).
     */
    private static byte[] encodeCommand(String... parts) {
        StringBuilder out = new StringBuilder("*").append(parts.length).append("\r\n");
        for (String part : parts) {
            out.append('$').append(part.getBytes(StandardCharsets.UTF_8).length).append("\r\n")
                    .append(part).append("\r\n");
        }
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }
}
