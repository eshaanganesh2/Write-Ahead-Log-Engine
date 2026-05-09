package WAL;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import javafx.application.Application;
import javafx.fxml.FXMLLoader;
import javafx.scene.Scene;
import javafx.scene.layout.VBox;
import javafx.stage.Stage;

public class Main extends Application {
	@Override
	public void start(Stage primaryStage) {
	    System.out.println("--- start() method entered---");
	    System.out.flush();
	    try {
	        System.out.println("---- About to load FXML----");
	        System.out.flush();

	        WALEngine engine = new WALEngine("database.log");
	        AuditLogger audit = new AuditLogger();
	        engine.setAuditLogger(audit);
	        engine.recover();
	        // if the number of recovery ops is hitting the checkpoint threshold, will do a checkpoint before accepting new client connections
		    new Thread(() -> {
		        try {
		            engine.createCheckpointIfNeeded();
		        } catch (IOException e) {
		            e.printStackTrace();
		        }
		    }).start();
	        engine.startTTLThread();

	        java.net.URL fxmlUrl = getClass().getResource("/WAL/Dashboard.fxml");
	        System.out.println("*** FXML URL resolved to: " + fxmlUrl);
	        System.out.flush();

	        if (fxmlUrl == null) {
	            System.err.println("CRITICAL: FXML is null, returning early");
	            return;
	        }

	        FXMLLoader loader = new FXMLLoader(fxmlUrl);
	        VBox root = loader.load();
	        System.out.println("*** FXML loaded successfully ***");
	        System.out.flush();

	        DashboardController controller = loader.getController();
	        if (controller != null) {
	            controller.setEngine(engine);
	        }
	        
	        audit.setAuditCallback(entry -> 
	        javafx.application.Platform.runLater(() -> 
	            controller.addAuditEntry(entry)));
	        
	        // Loading historical audit entries into the GUI
	        java.util.List<String> historicalEntries = audit.loadRecentAuditEntries(100);
	        
	        // Reversing the list so that the most recent ones are coming on the top
	        java.util.Collections.reverse(historicalEntries);
	        historicalEntries.forEach(entry -> controller.addAuditEntry(entry));

	        new Thread(() -> {
	            try (ServerSocket serverSocket = new ServerSocket(8080)) {
	                ExecutorService threadPool = Executors.newFixedThreadPool(20);
	                while (true) {
	                    Socket socket = serverSocket.accept();
	                    threadPool.execute(new ClientHandler(socket, engine, audit));
	                }
	            } catch (IOException e) { e.printStackTrace(); }
	        }).start();

	        primaryStage.setTitle("Write Ahead Log (WAL) Engine Simulator");
	        primaryStage.setScene(new Scene(root, 1300, 600));
	        System.out.println("** About to call primaryStage.show()***");
	        System.out.flush();
	        primaryStage.show();
	        System.out.println("***primaryStage.show() called successfully***");
	        System.out.flush();

	    } catch (Exception e) {
	        System.err.println("*** EXCEPTION in start(): *****");
	        e.printStackTrace();
	    }
	}

    public static void main(String[] args) {
    	Application.launch(Main.class, args);
    }
}