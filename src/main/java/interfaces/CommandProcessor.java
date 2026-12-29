package interfaces;

/**
 * Functional abstraction for applying a parsed RESP command to the server state.
 *
 * Keeps ReplicaHandshake decoupled from the concrete Redis server and its network/session
 * internals (Dependency Inversion Principle): the replica stream loop simply parses commands
 * and forwards tokens here without needing access to client-reply concerns.
 */
@FunctionalInterface
public interface CommandProcessor {

    /**
     * Executes a single parsed command represented as RESP tokens.
     *
     * @param tokens command name followed by its arguments (must be non-empty)
     * @throws InterruptedException if command execution is interrupted while waiting
     */
    void process(String[] tokens) throws InterruptedException;
}
