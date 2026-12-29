package entities;

import interfaces.Connection;
import interfaces.Registry;
import protocol.RespCodec;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class ReplicaRegistry implements Registry<Connection> {

    private final List<Connection> replicas = new CopyOnWriteArrayList<>();

    @Override
    public void register(Connection connection) {
        replicas.add(connection);
    }

    @Override
    public void unRegister(Connection connection) {
        // Guard against null so unexpected/early disconnects never throw NPE.
        if (connection == null) return;
        connection.clear();
        replicas.remove(connection);
    }

    @Override
    public void propagate(String[] tokens) {
        // Fast path: skip RESP encoding and allocation completely when no replicas are connected.
        if (replicas.isEmpty() || tokens == null || tokens.length == 0) return;

        // Reuse shared RESP encoder (DRY) instead of duplicating wire-encoding logic here.
        byte[] payload = RespCodec.encodeArray(tokens);
        for (Connection replica : replicas) {
            replica.queue(payload);
        }
    }
}
