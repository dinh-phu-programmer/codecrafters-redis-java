package entities;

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

    /** True between MULTI and EXEC/DISCARD. */
    public boolean isInTransaction() {
        return inTransaction;
    }

    /** MULTI: open a transaction. */
    public void beginTransaction() {
        inTransaction = true;
    }

    /** EXEC/DISCARD: close the transaction, so a following EXEC reports "EXEC without MULTI". */
    public void endTransaction() {
        inTransaction = false;
    }
}
