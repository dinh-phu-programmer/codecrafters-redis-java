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
 *   2. REPLCONF x2           <- later stage
 *   3. PSYNC                 <- later stage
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
    // Kept open after the handshake: later stages continue on this same connection (REPLCONF,
    // PSYNC and then the stream of propagated commands). volatile = safely visible to other threads.
    private volatile Socket masterConnection;

    public ReplicaHandshake(String masterHost, int masterPort) {
        this.masterHost = masterHost;
        this.masterPort = masterPort;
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
            out.write(encodeCommand("PING"));
            System.out.println("sending ping command to masters");
            out.flush();
            String reply = in.readLine();
            System.out.println("reply from master: "+ reply);
            if (!"+PONG".equals(reply)) {
                throw new IOException("Unexpected reply to PING from master: " + reply);
            }

            masterConnection = socket; // success: keep the connection for the next handshake steps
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
