package WAL;

import java.io.*;
import java.net.Socket;
import java.util.List;

public class ClientHandler implements Runnable {
    private final Socket socket;
    private final WALEngine engine;
    private final AuditLogger audit;

    public ClientHandler(Socket socket, WALEngine engine, AuditLogger audit) {
        this.socket = socket;
        this.engine = engine;
        this.audit = audit;
    }

    @Override
    public void run() {
    	String clientIp = socket.getInetAddress().getHostAddress();
    	// Notifying the GUI that someone joined
        if (engine.getListener() != null) {
            javafx.application.Platform.runLater(() -> engine.getListener().onClientConnect(clientIp));
        }
        try (
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {
            
        	String line;
            while ((line = in.readLine()) != null) {
                // Extracting the user command and the associated payload with it
                String[] parts = line.split(" ", 4);
                String command = parts[0].toUpperCase();

                try {
                    switch (command) {
                        // If user is trying to save key value pair to the in memory store
                        case "PUT":
                            if (parts.length < 4) {
                                out.println("ERROR: Usage: PUT <key> <ttlMs> <value...>");
                                break;
                            }
                            String key = parts[1];
                            
                            // if the ttl is 0, it means that it shouldnt expire
                            long ttl = Long.parseLong(parts[2]);
                            String value = parts[3];
                            //long ttl = (parts.length > 3) ? Long.parseLong(parts[3]) : 0;
                            
                            engine.put(key, value, ttl);
                            audit.logOperation(clientIp, "PUT", key, "SUCCESS");
                            out.println("OK");
                            break;
                         // If user is trying to get value for a key from the in memory store
                        case "GET":
                            String val = engine.get(parts[1]);
                            audit.logOperation(clientIp, "GET", parts[1], val != null ? "SUCCESS" : "NOT_FOUND");
                            // if value is not found, returning a not_found status to the client
                            out.println(val != null ? val : "NOT_FOUND");
                            break;
                        case "DELETE":
//                        	engine.delete(parts[1]);
                            String valDel = engine.delete(parts[1]);
                            
                            
//                            audit.logOperation(clientIp, "DELETE", parts[1], valDel);
                            audit.logOperation(clientIp, "DELETE", parts[1], valDel != null ? "SUCCESS" : "KEY_DOES_NOT_EXIST");
//                            out.println("OK");
                            out.println(valDel != null ? "OK" : "KEY_DOES_NOT_EXIST");
                            break;
                        case "SIMILAR":
                            if (parts.length < 3) {
                                out.println("ERROR: Usage: SIMILAR <topK> <query text...>");
                                break;
                            }
                            int topK = Integer.parseInt(parts[1]);
                            
                            // capturing after topK parameter as the query (by split limit 4)
                            String query = parts[2];
                            List<VectorIndex.SimilarityResult> results = engine.similar(query, topK);
                            if (results.isEmpty()) {
                                out.println("NO_RESULTS");
                            } else {
                                StringBuilder sb = new StringBuilder();
                                for (VectorIndex.SimilarityResult r : results) {
                                    sb.append(r.key).append(" -> ").append(engine.get(r.key)).append(" (").append(String.format("%.4f", r.score)).append(")\n");
                                    //System.out.println("");
                                }
                                out.println(sb.toString().trim());
                            }
                            audit.logOperation(clientIp, "SIMILAR", query, "SUCCESS");
                            break;
                        default:
                            out.println("ERROR: Unknown Command");
                    }
                } catch (Exception e) {
                	audit.logOperation(clientIp, command, parts[1], "FAILED: " + e.getMessage());
                    out.println("ERROR: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            System.err.println("Client disconnected: " + e.getMessage());
        }
        finally {
            // Notifying the GUI that someone left
            if (engine.getListener() != null) {
                javafx.application.Platform.runLater(() -> engine.getListener().onClientDisconnect(clientIp));
            }
            try {
            	socket.close(); 
            } catch (IOException e) {
            	e.printStackTrace(); 
            }
        }
    }
}