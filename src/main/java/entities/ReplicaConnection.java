package entities;

import interfaces.Connection;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.LinkedBlockingDeque;

public class ReplicaConnection implements Connection {

    private static final byte[] STOP = new byte[0];

    private final BlockingDeque<byte[]> queue = new LinkedBlockingDeque<>();
    private final OutputStream out;
    private volatile boolean closed;

    public ReplicaConnection(OutputStream socketOut) {
        this.out = new BufferedOutputStream(socketOut, 8196);
    }

    @Override
    public void drain() {
        try {
            while (true) {
                byte[] payload = queue.take();
                if (payload == STOP) return;
                out.write(payload);
                while ((payload = queue.poll()) != null) {
                    if (payload == STOP) return;
                    out.write(payload);
                }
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
            this.out.close();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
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
        queue.offer(payload);

    }
}
