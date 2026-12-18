package entities;

import java.util.ArrayList;
import java.util.List;

/**
 * State that belongs to ONE client connection (as opposed to Redis, which is shared by all).
 *
 * Each connection task creates its own instance and only that task's virtual thread touches
 * it, so no synchronization or volatile is needed (thread confinement). This keeps the
 * hot path lock-free.
 *
 * Today it holds just the "in transaction" flag. The next stage adds the queue of commands
 * here, so transaction state stays in one cohesive place (SRP) instead of loose locals in the
 * connection loop.
 */
public final class ClientSession {
    private boolean inTransaction;

    // Commands received after MULTI, in arrival order. Allocated lazily: most connections never
    // open a transaction, so they pay no memory for it.
    private List<String[]> queuedCommands;

    /** True between MULTI and EXEC/DISCARD. */
    public boolean isInTransaction() {
        return inTransaction;
    }

    /** MULTI: open a transaction. */
    public void beginTransaction() {
        inTransaction = true;
    }

    /** Stores a command to run at EXEC. O(1) amortized. The command is not executed here. */
    public void enqueue(String[] tokens) {
        if (queuedCommands == null) queuedCommands = new ArrayList<>();
        queuedCommands.add(tokens);
    }

    /**
     * Hands the queued commands to EXEC and empties the queue. Returns an immutable empty list
     * when nothing was queued, so callers never null-check. Ownership transfers to the caller.
     */
    public List<String[]> drainQueuedCommands() {
        List<String[]> drained = queuedCommands == null ? List.of() : queuedCommands;
        queuedCommands = null;
        return drained;
    }

    /** EXEC/DISCARD: close the transaction, so a following EXEC reports "EXEC without MULTI". */
    public void endTransaction() {
        inTransaction = false;
        queuedCommands = null;   // release the queued commands for GC
    }
}
