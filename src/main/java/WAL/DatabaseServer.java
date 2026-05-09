package WAL;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class DatabaseServer {
    public static void main(String[] args) {
        try{
            // Initialize the database engine
            WALEngine engine = new WALEngine("database.log");
            AuditLogger audit = new AuditLogger();
            
            // Running recovery before operations start, to apply pending operations to the in memory store
            engine.recover();
            
            // Checkpointing thread to run every 5 mins
            ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
            scheduler.scheduleAtFixedRate(() -> {
                try {
                    engine.createCheckpoint();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }, 5, 5, TimeUnit.MINUTES);

            // Starting the TCP Server
            ServerSocket serverSocket = new ServerSocket(8080);
            
            // Handling 20 clients at a time
            ExecutorService threadPool = Executors.newFixedThreadPool(20);
            while (true) {
                // Socket clientSocket = serverSocket.accept();
                // new Thread(new ClientHandler(clientSocket, engine)).start();
                Socket socket = serverSocket.accept();
                threadPool.execute(new ClientHandler(socket, engine, audit));
            }
        }
        catch(IOException ex){
            System.out.println("Encountered IOException");
        }
    }
}