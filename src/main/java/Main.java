import entities.Redis;
import entities.ReplicationInfo;

public class Main {

    public static void main(String[] args) {
        int port = 6379;
        // No --replicaof flag means this server is a master (keeps earlier stages working).
        ReplicationInfo replication = ReplicationInfo.master();

        // Scan ALL arguments once. The old loop had a `break` after --port, which would have
        // hidden any flag placed after it (e.g. "--port 6380 --replicaof ...").
        for (int i = 0; i < args.length; i++) {
            switch (args[i].toLowerCase()) {
                case "--port", "-p" -> port = Integer.parseInt(args[++i]);
                case "--replicaof" -> replication = parseReplicaOf(args[++i]);
                default -> { /* unknown flags are ignored */ }
            }
        }

        Redis redis = new Redis(port, replication);
        System.out.println("Redis Server Listening on port: " + port);
        redis.operation();
    }

    /**
     * Parses the value of --replicaof, which is ONE argument holding "<host> <port>"
     * (e.g. "localhost 6379"), into a replica configuration.
     */
    private static ReplicationInfo parseReplicaOf(String value) {
        String[] parts = value.trim().split("\\s+");
        if (parts.length != 2) {
            throw new IllegalArgumentException("--replicaof expects \"<host> <port>\", got: " + value);
        }
        return ReplicationInfo.replicaOf(parts[0], Integer.parseInt(parts[1]));
    }
}
