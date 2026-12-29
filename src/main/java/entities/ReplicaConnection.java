package entities;

import interfaces.Connection;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class ReplicaConnection implements Connection {

    private static final byte[] STOP = new byte[0];

    /**
     * Max bytes allowed to wait in the queue for ONE replica. A replica that stops reading (or
     * cannot keep up) used to make this queue grow without limit: ~1.8 GB of extra heap in 5 s
     * under load, long GC pauses, and eventually OutOfMemoryError for the whole master. Past this
     * limit the replica is disconnected instead; it can reconnect and run PSYNC again.
     * Bounded by BYTES, not by command count, because commands vary from a few bytes to many MB.
     */
    private static final long MAX_QUEUED_BYTES = 64L * 1024 * 1024;

    private final BlockingDeque<byte[]> queue = new LinkedBlockingDeque<>();
    // Bytes currently waiting in `queue` (added by queue(), subtracted by the writer in drain()).
    private final AtomicLong queuedBytes = new AtomicLong();
    // Makes the "replica too slow" shutdown run (and log) only once, however many threads hit it.
    private final AtomicBoolean dropped = new AtomicBoolean();
    // The raw socket stream. Kept so a slow replica can be cut off by closing the socket itself:
    // closing the BufferedOutputStream instead would block behind the writer thread, which is
    // stuck inside a write to that very replica.
    private final OutputStream socketOut;
    private final OutputStream out;
    private volatile boolean closed;

    public ReplicaConnection(OutputStream socketOut) {
        this.socketOut = socketOut;
        this.out = new BufferedOutputStream(socketOut, 8196);
    }

    @Override
    public void drain() {
        try {
            while (true) {
                byte[] payload = queue.take();
                if (payload == STOP) return;
                queuedBytes.addAndGet(-payload.length);   // taken off the queue: frees budget
                out.write(payload);
                while ((payload = queue.poll()) != null) {
                    if (payload == STOP) return;
                    queuedBytes.addAndGet(-payload.length);
                    System.out.println("write to replica: "+ payload);
                    out.write(payload);
                }
                System.out.println("write to replica: "+ payload);
                out.flush();
            }
        } catch (Exception e) {
            System.out.println("Replica write failed: " + e.getMessage());
        } finally {
            this.clear();
        }
    }

    @Override
    public void clear() {
        closed = true;

        try {
            this.out.close();} catch (IOException e) {
            // Best-effort cleanup. Throwing here (it is called from finally blocks) would skip
            // ReplicaRegistry.unRegister's remove() and leak a dead replica in the registry,
            // which is what happens when closing a replica that was cut off for being too slow.
            System.out.println("Replica close failed: " + e.getMessage());
        }
        this.queue.clear();           // pending data is useless for a closed link; frees memory
        this.queuedBytes.set(0);
        this.queue.offer(STOP);
    }

    @Override
    public void startStream() {
        Thread.ofVirtual().name("replica-writer").start(this::drain);
    }

    @Override
    public void queue(byte[] payload) {
        if (closed) return;
        this.closed = false;
        if (queuedBytes.addAndGet(payload.length) > MAX_QUEUED_BYTES) {
            dropSlowReplica();   // too much waiting for this replica: disconnect it, never grow unbounded
            return;
        }
        queue.offer(payload);

    }

    /**
     * Disconnects a replica that is not reading fast enough. Marks it closed so nothing more is
     * queued, frees what is queued, wakes the writer, and closes the SOCKET so a writer blocked in
     * a socket write fails immediately. The writer's and the connection handler's normal cleanup
     * (clear() / unRegister) then runs and removes the replica from the registry.
     */
    private void dropSlowReplica() {
        if (!dropped.compareAndSet(false, true)) return;
        closed = true;
        queue.clear();
        queuedBytes.set(0);
        queue.offer(STOP);
        try {
            socketOut.close();
        } catch (IOException ignored) {
            // already broken: that is the point
        }
        System.out.println("Replica is too slow (over " + MAX_QUEUED_BYTES + " queued bytes); disconnected");
    }
}
