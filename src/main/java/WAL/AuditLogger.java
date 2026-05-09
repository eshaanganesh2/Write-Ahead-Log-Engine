package WAL;

import java.sql.*;

public class AuditLogger {
    private Connection conn;
    
    private java.util.function.Consumer<String> auditCallback;

    public void setAuditCallback(java.util.function.Consumer<String> cb) {
        this.auditCallback = cb;
    }


    public AuditLogger() {
        try {
            conn = DriverManager.getConnection("jdbc:sqlite:metadata.db");
            Statement stat = conn.createStatement();
            // Table for storing client connection histories
            stat.executeUpdate("CREATE TABLE IF NOT EXISTS connections (id INTEGER PRIMARY KEY, ip TEXT, timestamp DATETIME)");
            // Table for history of operations performed by the different clients
            stat.executeUpdate("CREATE TABLE IF NOT EXISTS ops_log (id INTEGER PRIMARY KEY, client_ip TEXT, op_type TEXT, key TEXT, status TEXT, ts DATETIME DEFAULT (datetime('now', 'localtime')))");
        } catch (SQLException e) {
        	e.printStackTrace(); 
        }
    }

    public void logOperation(String ip, String type, String key, String status) {
        if (conn == null) {
        	return;
        }
        try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO ops_log(client_ip, op_type, key, status) VALUES (?, ?, ?, ?)")) {
            pstmt.setString(1, ip);
            pstmt.setString(2, type);
            pstmt.setString(3, key);
            pstmt.setString(4, status);
            pstmt.executeUpdate();
            
            // Notifying the GUI
            if (auditCallback != null) {
//                String entry = type + " " + key + " [" + status + "] from " + ip;
//                auditCallback.accept(entry);
            	
            	// Adding timestamps to the log entry
            	java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            	// Making sure the timestamp stored is from the new york timezone so that there is consistency with times stored with other parts of the application
            	sdf.setTimeZone(java.util.TimeZone.getTimeZone("America/New_York"));
            	String timestamp = sdf.format(new java.util.Date());
                String entry = type + " " + key + " [" + status + "] from " + ip + " at " + timestamp;
                auditCallback.accept(entry);
            }
        } catch (SQLException e) {
            System.err.println("AuditLogger.logOperation failed: " + e.getMessage());
        }
    }
    
    public java.util.List<String> loadRecentAuditEntries(int limit) {
        java.util.List<String> entries = new java.util.ArrayList<>();
        if (conn == null) {
        	return entries;
        }
        // Running a precompiled SQL statememtn for obtaining the recent audit entries
//      try (PreparedStatement pstmt = conn.prepareStatement("SELECT op_type, status, ts AT ops_log FROM client_ip, " +"ORDER BY id DESC LIMIT ?")) {
        try (PreparedStatement pstmt = conn.prepareStatement("SELECT op_type, key, status, client_ip, ts FROM ops_log " +"ORDER BY id DESC LIMIT ?")) {
            pstmt.setInt(1, limit);
            ResultSet rs = pstmt.executeQuery();
            while (rs.next()) {
                entries.add(rs.getString("op_type") + " " + rs.getString("key") +" [" + rs.getString("status") + "] from " + rs.getString("client_ip") + " at " + rs.getString("ts"));
            }
        } catch (SQLException e) {
            System.err.println("Failed to load audit entries: " + e.getMessage());
        }
        return entries;
    }
}