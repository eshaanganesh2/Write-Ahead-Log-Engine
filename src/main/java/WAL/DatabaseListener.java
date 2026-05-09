package WAL;

public interface DatabaseListener {
    void onUpdate(String key, String value, long seq, String action);
    void onClientConnect(String ip);
    void onClientDisconnect(String ip);
    void onCheckpoint(long seq);
}
