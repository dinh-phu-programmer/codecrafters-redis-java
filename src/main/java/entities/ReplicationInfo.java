package entities;

import java.security.SecureRandom;
import java.util.HexFormat;

/**
 * Immutable snapshot of this server's replication setup, used to answer "INFO replication".
 *
 * Single responsibility: it only knows replication facts and how to print them in INFO format,
 * so Redis.java doesn't need to know the field names or layout.
 *
 * Immutable on purpose: the role is fixed at startup (master by default, slave once --replicaof
 * is supported), so the section text is built ONCE here and every INFO call just returns it.
 * That makes it thread-safe without locks and allocation-free on the hot path.
 */
public final class ReplicationInfo {

    /** Server role as Redis spells it in the INFO output. */
    public enum Role {
        MASTER("master"),
        SLAVE("slave");

        private final String label;

        Role(String label) {
            this.label = label;
        }
    }

    // Shared and thread-safe; used only at startup, so its cost doesn't matter.
    private static final SecureRandom RANDOM = new SecureRandom();
    // The replication offset starts at 0 on boot: no bytes have been streamed to any replica yet.
    private static final long INITIAL_OFFSET = 0L;

    /**
     * Creates a new replication ID: 40 hex characters (20 random bytes), the same shape real Redis
     * uses. Hex digits are alphanumeric, so it satisfies "40-character alphanumeric string".
     * A new ID per boot matches Redis, which resets its ID whenever it restarts.
     */
    private static String generateReplicationId() {
        byte[] bytes = new byte[20];
        RANDOM.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private final Role role;
    // Where the master lives. Only set for a replica (null for a master); the replication
    // handshake in a later stage will connect to it.
    private final String masterHost;
    private final int masterPort;
    // Pre-rendered "# Replication" section (header + "key:value" lines, each ending in \r\n).
    private final String section;
    // Identifies this server's dataset history; fixed for the lifetime of the process.
    private final String replicationId;

    // Private: callers go through the named factories below, so an invalid combination
    // (e.g. a master with a master host) can't be created.
    private ReplicationInfo(Role role, String masterHost, int masterPort) {
        this.role = role;
        this.masterHost = masterHost;
        this.masterPort = masterPort;
        this.replicationId = generateReplicationId();
        // The section is pre-rendered once because every value in it is constant for now.
        // When the offset starts growing (command propagation stage) it will become an AtomicLong
        // and this line will move into render().
        this.section = "# Replication\r\n"
                + "role:" + role.label + "\r\n"
                + "master_replid:" + replicationId + "\r\n"
                + "master_repl_offset:" + INITIAL_OFFSET + "\r\n";
    }

    /** Default configuration: no --replicaof flag. */
    public static ReplicationInfo master() {
        return new ReplicationInfo(Role.MASTER, null, 0);
    }

    /** Configuration for --replicaof "<host> <port>". */
    public static ReplicationInfo replicaOf(String masterHost, int masterPort) {
        return new ReplicationInfo(Role.SLAVE, masterHost, masterPort);
    }

    public String masterHost() {
        return masterHost;
    }

    public int masterPort() {
        return masterPort;
    }

    public Role role() {
        return role;
    }

    public String replicationId() {
        return replicationId;
    }

    /** The INFO "replication" section as plain text (not yet RESP-encoded). */
    public String render() {
        return section;
    }
}
