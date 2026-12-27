package entities;

import interfaces.Connection;
import interfaces.Registry;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class ReplicaRegistry implements Registry<Connection> {

    private final List<Connection> replicas = new CopyOnWriteArrayList<>();
    private static final byte[] CRLF = "\r\n".getBytes(StandardCharsets.UTF_8);

    @Override
    public void register(Connection connection) {
        replicas.add(connection);
    }

    @Override
    public void unRegister(Connection connection) {
        connection.clear();
        replicas.remove(connection);
    }

    @Override
    public void propagate(String[] tokens) {

        byte[] payload = null;
        try {
            payload = encode(tokens);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        synchronized (replicas){
            for (Connection replica : replicas){
                replica.queue(payload);
            }
        }

    }

    private byte[] encode(String... args) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(("*" + args.length).getBytes(StandardCharsets.US_ASCII));
        out.write(CRLF);

        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
            out.write(("$" + bytes.length).getBytes(StandardCharsets.US_ASCII));
            out.write(CRLF);
            out.write(bytes);
            out.write(CRLF);
        }
        return out.toByteArray();
    }
}
