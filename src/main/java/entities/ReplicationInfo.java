package entities;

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

    private final Role role;
    // Where the master lives. Only set for a replica (null for a master); the replication
    // handshake in a later stage will connect to it.
    private final String masterHost;
    private final int masterPort;
    // Pre-rendered "# Replication" section (header + "key:value" lines, each ending in \r\n).
    private final String section;

    // Private: callers go through the named factories below, so an invalid combination
    // (e.g. a master with a master host) can't be created.
    private ReplicationInfo(Role role, String masterHost, int masterPort) {
        this.role = role;
        this.masterHost = masterHost;
        this.masterPort = masterPort;
        // More fields (connected_slaves, master_replid, master_repl_offset...) will be appended
        // here in later stages; the pre-rendering approach stays the same.
        this.section = "# Replication\r\n" + "role:" + role.label + "\r\n";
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

    /** The INFO "replication" section as plain text (not yet RESP-encoded). */
    public String render() {
        return section;
    }
}
