package entities;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * State that belongs to ONE client connection (as opposed to Redis, which is shared by all).
 *
 * Each connection task creates its own instance and only that task's virtual thread touches
 * it, so no synchronization is needed (thread confinement). This keeps the hot path lock-free.
 * The one exception is the WATCH "dirty" flag, which other connections' threads set (volatile).
 *
 * It holds all per-connection transaction state in one cohesive place (SRP): the MULTI flag,
 * the queued commands and the WATCH state, instead of loose locals in the connection loop.
 */
public final class ClientSession {
    private boolean inTransaction;

    // Commands received after MULTI, in arrival order. Allocated lazily: most connections never
    // open a transaction, so they pay no memory for it.
    private List<String[]> queuedCommands;

    // Keys this connection WATCHes (lazy: most connections never WATCH).
    private Set<String> watchedKeys;
    // Written by OTHER connections' threads (via WatchRegistry.touch), read by this one at EXEC,
    // so it must be volatile. Everything else in this class stays thread-confined.
    private volatile boolean dirty;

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

    /** @return true if the key was newly added, false if it was already watched. */
    public boolean addWatchedKey(String key) {
        if (watchedKeys == null) watchedKeys = new HashSet<>();
        return watchedKeys.add(key);
    }

    public Set<String> watchedKeys() {
        return watchedKeys == null ? Set.of() : watchedKeys;
    }

    /** A watched key was modified (called from another connection's thread). */
    public void markDirty() {
        dirty = true;
    }

    public boolean isDirty() {
        return dirty;
    }

    /** Drops all watch state. Called after EXEC (success or abort), DISCARD and disconnect. */
    public void clearWatch() {
        watchedKeys = null;
        dirty = false;
    }
}
