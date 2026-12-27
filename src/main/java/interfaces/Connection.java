package interfaces;

public interface Connection {

    void drain();

    void clear();
    void startStream();
    void queue(byte[] payload);
}
