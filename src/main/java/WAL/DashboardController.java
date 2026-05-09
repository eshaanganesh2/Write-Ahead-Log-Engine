package WAL;

import javafx.fxml.FXML;
import javafx.scene.control.TableView;
import javafx.scene.control.ListView;
import javafx.scene.control.TableColumn;
import java.util.Map;

import java.io.IOException;
import java.io.RandomAccessFile;

public class DashboardController implements DatabaseListener {
    private WALEngine engine;
    @FXML private TableView<EntryModel> stateTable;
    @FXML private TableColumn<EntryModel, String> keyColumn;
    @FXML private TableColumn<EntryModel, String> valueColumn;
    @FXML private ListView<String> logList;
    @FXML private ListView<String> clientList;
    private final Map<String, Integer> clientCounts = new java.util.HashMap<>();
    @FXML private ListView<String> auditList;

    public void setEngine(WALEngine engine) {
        this.engine = engine;
        this.engine.setListener(this);
        // Loading the initial state into the table
        engine.getRecentLogEntries().forEach(entry -> logList.getItems().add(entry));
        refreshTable();
    }
    
    // Defining the steps if hard crash is triggered via the GUI
    @FXML
    public void handleHardCrash() {
        System.err.println("CRITICAL: Hard crash triggered from GUI.");
        System.exit(1);
    }

    @FXML
    public void handleCorruptLog() {
        try (RandomAccessFile raf = new RandomAccessFile("database.log", "rw")) {
            long fileLen = raf.length();
            if (fileLen < 8) {
                System.out.println("Log too small to corrupt safely!");
                return;
            }
            
//            int x=raf.length();
//            System.out.ptintln("The file length is " + x + " bytes");
//            raf.seek(x-8-8);
//            raf.writeLong(0);
            
            // Corrupting the last record in the file
            // For that im extracting the last 8 bytes and overwriting it with 0 to corrupt it
            raf.seek(fileLen - 8);
            raf.writeLong(0L);
            System.out.println("Corrupted checksum of last WAL record. " + "Restart to see torn write detection.");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    @FXML
    public void handleWALOnlyCrash() {
        engine.crashBeforeMapUpdate = true;
        System.out.println("Next write (PUT/DELETE) will crash after WAL but before Map.");
    }

    @FXML
    public void handleTornWriteSimulation() {
        engine.shouldTornWrite = true;
        System.out.println("Next write (PUT/DELETE) will be a torn write (partial).");
    }
    
    @FXML
    public void initialize() {
    	// Creating a linkage between the key property from entrymodel to the keycolumn for the UI
        keyColumn.setCellValueFactory(cellData -> cellData.getValue().keyProperty());
        
        // Creating a linkage between the value property from entrymodel to the value column for the UI
        valueColumn.setCellValueFactory(cellData -> cellData.getValue().valueProperty());
        
        valueColumn.setCellFactory(col -> new javafx.scene.control.TableCell<EntryModel, String>() {
            private final javafx.scene.control.TextArea textArea = new javafx.scene.control.TextArea();
            {
                textArea.setWrapText(true);
                textArea.setEditable(false);
                textArea.setStyle("-fx-background-color: transparent; -fx-border-color: transparent;");
                textArea.setPrefRowCount(2);
                textArea.setPrefHeight(60);
                // Remove setMaxHeight so the TextArea can show its own scrollbar
                // ScrollBar appears automatically when content exceeds PrefHeight
            }
            @Override
            protected void updateItem(String item, boolean empty) {
                super.updateItem(item, empty);
                if (empty || item == null) {
                    setGraphic(null);
                } else {
                    textArea.setText(item);
                    setGraphic(textArea);
                }
            }
        });
    }

    @Override
    public void onUpdate(String key, String value, long seq, String action) {
        // Log for registering the newly performed operation in the Write-ahead log table in the GUI
        javafx.application.Platform.runLater(() -> {
            logList.getItems().add(0, "Seq " + seq + ": " + action + " " + key);
            refreshTable();
        });
    }

    private void refreshTable() {
        // Getting the data from the engine's map and converting it to EntryModels
        javafx.collections.ObservableList<EntryModel> data = javafx.collections.FXCollections.observableArrayList();
        
        engine.getInternalMap().entrySet().stream().filter(e -> !e.getValue().isExpired()).sorted(java.util.Map.Entry.comparingByKey()).forEach(e -> data.add(new EntryModel(e.getKey(), e.getValue().value)));

        stateTable.setItems(data);
    }
    
    @Override
    public void onClientConnect(String ip) {
        javafx.application.Platform.runLater(() -> {
            clientCounts.merge(ip, 1, Integer::sum);
            refreshClientList();
        });
    }

    @Override
    public void onClientDisconnect(String ip) {
        javafx.application.Platform.runLater(() -> {
            clientCounts.computeIfPresent(ip, (k, v) -> v <= 1 ? null : v - 1);
            refreshClientList();
        });
    }
    
    @Override
    public void onCheckpoint(long seq) {
        javafx.application.Platform.runLater(() -> {
//        	System.out.println("Checkpoint here!!!!!");
            logList.getItems().clear();
            logList.getItems().add("--- Checkpoint taken at Seq " + seq + " ---");
        });
    }
    
    private void refreshClientList() {
        clientList.getItems().clear();
//        System.out.println("Is client list coming????");
        clientCounts.forEach((ip, count) -> clientList.getItems().add(ip + " (" + count + " connections)"));
    }
    
    public void addAuditEntry(String entry) {
        auditList.getItems().add(0, entry);
    }
}