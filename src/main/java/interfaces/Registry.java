package interfaces;

public interface Registry<T> {
    void register(T t);
    void unRegister(T t);

    void propagate(String[] tokens);
}
