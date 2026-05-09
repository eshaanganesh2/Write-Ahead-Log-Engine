package WAL;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

public class WALEngine {

    class Entry {
        String value;
        // Im setting the current timestamp + ttl value as the expiryTime
        long expiryTime;

        Entry(String value, long ttlMillis) {
            this.value = value;
            // If ttlMillis is 0, im treating it as never expires
            this.expiryTime = (ttlMillis > 0) ? (System.currentTimeMillis() + ttlMillis) : Long.MAX_VALUE;
        }

        boolean isExpired() {
            return System.currentTimeMillis() > expiryTime;
        }
    }

    private final AtomicLong currentSeq = new AtomicLong(0);
    private final ConcurrentHashMap<String, Entry> kvStore = new ConcurrentHashMap<>();
    private final ReentrantLock writeLock = new ReentrantLock();
    private final File walFile;
    // Counter for storing the number of operations that have passed since last checkpoint was done
    private final AtomicInteger opsSinceLastCheckpoint = new AtomicInteger(0);
    private final int CHECKPOINT_THRESHOLD = 5;
    
    private final VectorIndex vectorIndex = new VectorIndex();
    private final OllamaClient ollamaClient = new OllamaClient();
    private AuditLogger auditLogger;

    public void setAuditLogger(AuditLogger auditLogger) {
        this.auditLogger = auditLogger;
    }
    //private long currentSeq = 0;

    // Listeners to inform the GUI about a state change
    private DatabaseListener listener;
    public void setListener(DatabaseListener l) {
    	this.listener = l; 
        if (pendingCheckpointSeq >= 0) {
        	//System.out.println("Hi");
            listener.onCheckpoint(pendingCheckpointSeq);
            pendingCheckpointSeq = -1;
        }
    	
    }

    public boolean crashBeforeMapUpdate = false;
    public boolean shouldTornWrite = false;
    
    private final AtomicInteger pendingEmbeddings = new AtomicInteger(0);
    
    private volatile long pendingCheckpointSeq = -1;

    public WALEngine(String walPath) {
        this.walFile = new File(walPath);
    }
    
    public DatabaseListener getListener() {
        return this.listener;
    }

    public void recover() throws IOException {
        long lastSnapshotSeq = 0;
        int replayedCount = 0;

        // Loading the Snapshot first if it exists
        File snapFile = new File(snapshotPath);
        if (snapFile.exists()) {
            try (DataInputStream dis = new DataInputStream(new FileInputStream(snapFile))) {
                lastSnapshotSeq = dis.readLong();
                int entryCount = dis.readInt();
                for (int i = 0; i < entryCount; i++) {
                    String k = dis.readUTF();
                    String v = dis.readUTF();
                    long expiry = dis.readLong();
                    
                    Entry recoveredEntry = new Entry(v, 0);
                    // Restoring the saved timestamp
                    recoveredEntry.expiryTime = expiry;
                    
                    kvStore.put(k, recoveredEntry);
                }
                // Restoring the vector index from the snapshot
                vectorIndex.deserialize(dis);
                currentSeq.set(lastSnapshotSeq);
                System.out.println("Loaded " + entryCount + " entries from snapshot(upto Seq: " + lastSnapshotSeq+")");
            }
        }

        // Checking if the WAL file exists, if it dosent exist, im returning
        if (!walFile.exists()) return;
        
        
       // int replayedCount = 0;
        
        // Variable to hold where the corrupted record was found
        long truncatePosition = -1;

        // If WAL file exists, im replaying all the events in the file sequentially
        try (RandomAccessFile raf = new RandomAccessFile(walFile, "r")) {
            while (raf.getFilePointer() < raf.length()) {
                long recordStart = raf.getFilePointer();

                // If sufficient bytes are not present for a record, that means its a torn or corrupted record and hence i'm truncating starting from here
//                if (raf.length() - recordStart < 8 + 1 + 8 + 4 + 4 + 8) {
//                    truncatePosition = recordStart;
//                    System.err.println("Incomplete Record at position " + recordStart + ". Truncating.");
//                    break;
//                }
//
//                long seq = raf.readLong();
//
//                if (seq <= lastSnapshotSeq) {
//                    byte op = raf.readByte();
//                    raf.readLong();
//                    int kLen = raf.readInt();
//                    raf.skipBytes(kLen);
//                    int vLen = raf.readInt();
//                    raf.skipBytes(vLen);
//                    raf.skipBytes(8);
//                    continue;
//                }
//
//                byte op = raf.readByte();
//                long expiry = raf.readLong();
//                int kLen = raf.readInt();
//                byte[] kBuf = new byte[kLen];
//                raf.readFully(kBuf);
//                int vLen = raf.readInt();
//                byte[] vBuf = new byte[vLen];
//                raf.readFully(vBuf);
                
                
                // Checking the size of the minimum fixed header (mandatory fields): seq(8) + op(1) + expiry(8) = 17 bytes
                if (raf.length() - recordStart < 17) {
                    truncatePosition = recordStart;
                    System.err.println("Incomplete header at position " + recordStart + ". Truncating.");
                    break;
                }

                long seq = raf.readLong();
                byte op = raf.readByte();
                long expiry = raf.readLong();
                
                if (seq <= lastSnapshotSeq) {
                    if (raf.length() - raf.getFilePointer() < 4) {
                    	truncatePosition = recordStart; 
                    	break; 
                    }
                    int kLen = raf.readInt();
                    if (kLen < 0 || kLen > 65536 || raf.length() - raf.getFilePointer() < kLen) { 
                    	truncatePosition = recordStart; 
                    	break; 
                    }
                    raf.skipBytes(kLen);
                    if (raf.length() - raf.getFilePointer() < 4) { 
                    	truncatePosition = recordStart; 
                    	break; 
                    }
                    int vLen = raf.readInt();
                    if (vLen < 0 || vLen > 1048576 || raf.length() - raf.getFilePointer() < vLen) { 
                    	truncatePosition = recordStart; 
                    	break; 
                    }
                    raf.skipBytes(vLen);
                    raf.skipBytes(8); // skipping the checksum
                    continue;
                }

                // Checking if the key length prefix is readable
                if (raf.length() - raf.getFilePointer() < 4) {
                    truncatePosition = recordStart;
                    System.err.println("Incomplete key length at Seq: " + seq + ". Truncating.");
                    break;
                }
                int kLen = raf.readInt();

                // Validating that the key length is proper and that the bytes exist
                if (kLen < 0 || kLen > 65536 || raf.length() - raf.getFilePointer() < kLen) {
                    truncatePosition = recordStart;
                    System.err.println("Incomplete key bytes at Seq: " + seq + ". Truncating.");
                    break;
                }
                byte[] kBuf = new byte[kLen];
                raf.readFully(kBuf);

                // Checking that the value length prefix is readable
                if (raf.length() - raf.getFilePointer() < 4) {
                    truncatePosition = recordStart;
                    System.err.println("Incomplete value length at Seq: " + seq + ". Truncating.");
                    break;
                }
                int vLen = raf.readInt();

                // Validating that the value length is proper and that bytes exist
                if (vLen < 0 || vLen > 1048576 || raf.length() - raf.getFilePointer() < vLen) {
                    truncatePosition = recordStart;
                    System.err.println("Incomplete value bytes at Seq: " + seq + ". Truncating.");
                    break;
                }
                byte[] vBuf = new byte[vLen];
                raf.readFully(vBuf);

                // Checking that the checksum bytes exist
                if (raf.length() - raf.getFilePointer() < 8) {
                    truncatePosition = recordStart;
                    System.err.println("Incomplete checksum at Seq: " + seq + ". Truncating.");
                    break;
                }
                
                long storedChecksum = raf.readLong();

                // Reconstructing and verifying the checksum
                int dataSize = 8 + 1 + 8 + 4 + kLen + 4 + vLen;
                ByteBuffer validationBuffer = ByteBuffer.allocate(dataSize);
                validationBuffer.putLong(seq);
                validationBuffer.put(op);
                validationBuffer.putLong(expiry);
                validationBuffer.putInt(kLen);
                validationBuffer.put(kBuf);
                validationBuffer.putInt(vLen);
                validationBuffer.put(vBuf);

                CRC32 crc = new CRC32();
                crc.update(validationBuffer.array());
                long computedChecksum = crc.getValue();

                // If checksum dosent match, its a corrupted record and all writes after this point must be discarded
                if (computedChecksum != storedChecksum) {
                    System.err.println("TORN WRITE DETECTED at Seq: " + seq + ", position: " + recordStart + ". Truncating log here.");
                    // Storing the position from where to truncate
                    truncatePosition = recordStart;
                    break;
                }

                // Applying a valid record
                String key = new String(kBuf);
                String val = new String(vBuf);
                if (op == LogRecord.OP_PUT) {
                    Entry e = new Entry(val, 0);
                    e.expiryTime = expiry;
                    kvStore.put(key, e);
                    // Regenerating embedding from the recovered value
                    final String recoveredKey = key;
                    final String recoveredVal = val;
                  //  new Thread(() -> {
                    float[] embedding = ollamaClient.embed(recoveredVal);
                    if (embedding != null) {
                        vectorIndex.put(recoveredKey, embedding);
                    }
//                    }).start();
                } else {
                    kvStore.remove(key);
                }
                addLogEntry("Seq " + seq + ": " + (op == LogRecord.OP_PUT ? "PUT" : "DELETE") + " " + key);
                currentSeq.set(seq);
                replayedCount++;
            }
        }

        // Truncating the log at the corruption point so that all future writes are clean
        if (truncatePosition >= 0) {
            try (FileOutputStream fos = new FileOutputStream(walFile, true)) {
                fos.getChannel().truncate(truncatePosition);
                System.out.println("WAL truncated at position " + truncatePosition + ". Log is clean for future writes.");
            }
        }

        opsSinceLastCheckpoint.set(replayedCount);
        System.out.println("Recovery complete. " + replayedCount + " records replayed. Next checkpoint in " + (CHECKPOINT_THRESHOLD - replayedCount) + " operations.");
        opsSinceLastCheckpoint.set(replayedCount);
    }
    
    public List<VectorIndex.SimilarityResult> similar(String queryText, int topK) {
        float[] queryEmbedding = ollamaClient.embed(queryText);
        if (queryEmbedding == null) {
            System.err.println("Failed to generate embedding for query: " + queryText);
            return Collections.emptyList();
        }
        return vectorIndex.findSimilar(queryEmbedding, topK);
    }

    public void put(String key, String value, long ttlMillis) throws IOException {
        writeLock.lock();
        try {
            long absoluteExpiry = (ttlMillis > 0) ? (System.currentTimeMillis() + ttlMillis) : Long.MAX_VALUE;
            LogRecord record = new LogRecord();
            record.sequenceNumber = currentSeq.incrementAndGet();
            record.operation = LogRecord.OP_PUT;
            record.key = key;
            record.value = value;
            record.expiryTime = absoluteExpiry;

            appendToLog(record);
            addLogEntry("Seq " + record.sequenceNumber + ": PUT " + key);

            if (crashBeforeMapUpdate) {
            	System.out.println("auditLogger "+auditLogger);
                if (auditLogger != null) {
                    auditLogger.logOperation("server", "PUT", key, "CRASHED_AFTER_WAL");
                }
                System.err.println("CRITICAL: WAL sync successful. Crashing before HashMap update...");
                System.exit(1); 
            }
            Entry newEntry = new Entry(value, 0); 
            newEntry.expiryTime = absoluteExpiry;
            kvStore.put(key, newEntry);
            
            final String valueForEmbedding = value;
            final String keyForEmbedding = key;
            pendingEmbeddings.incrementAndGet();
            new Thread(() -> {
            	try {
	                float[] embedding = ollamaClient.embed(valueForEmbedding);
	                if (embedding != null) {
	                    vectorIndex.put(keyForEmbedding, embedding);
	                    System.out.println("Embedding stored for key: " + keyForEmbedding);
	                }
            	} finally {
                    pendingEmbeddings.decrementAndGet();
                }
            	
            }).start();
            
            if (listener != null) {
                listener.onUpdate(key, value, record.sequenceNumber, "PUT");
            }

            // Checking if checkpoint needs to be triggered
            if (opsSinceLastCheckpoint.incrementAndGet() >= CHECKPOINT_THRESHOLD) {
                // Triggering checkpoint in a background thread so that the client isnt blocked
            	System.out.println("Checkpoint created at Seq: "+record.sequenceNumber);
                new Thread(() -> {
                    try {
                        createCheckpoint();
                    } catch (IOException e) {
                        e.printStackTrace();
                    }
                }).start();
                
                opsSinceLastCheckpoint.set(0);
            }
            
        } finally {
            writeLock.unlock();
        }
    }

    public String get(String key) {
        Entry entry = kvStore.get(key);
        // If the key dosent exist or the TTL time has elapsed, returning null
        if (entry == null || entry.isExpired()) {
            return null; 
        }
        return entry.value;
    }
    
    public String delete(String key) throws IOException {
//    	String val=get(key);
    	if(get(key)==null) {
    		return null;
    	}
    	
        writeLock.lock();
        Entry entry = null;
        try {
            LogRecord record = new LogRecord();
            record.sequenceNumber = currentSeq.incrementAndGet();
            record.operation = LogRecord.OP_DELETE;
            record.key = key;
            record.value = "";
            record.expiryTime = Long.MAX_VALUE;

            appendToLog(record);
            // Adding the log entry for the delete operation
            addLogEntry("Seq " + record.sequenceNumber + ": DELETE " + key);
            if (crashBeforeMapUpdate) {
            	System.out.println("auditLogger "+auditLogger);
                if (auditLogger != null) {
                    auditLogger.logOperation("server", "DELETE", key, "CRASHED_AFTER_WAL");
                }
                System.err.println("CRITICAL: WAL sync successful. Crashing before HashMap update...");
                System.exit(1); 
            }
//            kvStore.remove(key);
            entry = kvStore.remove(key);
            vectorIndex.remove(key);

            if (listener != null) {
                listener.onUpdate(key, null, record.sequenceNumber, "DELETE");
            }
            // Checkpoint logic must trigger on delete as well as put
            if (opsSinceLastCheckpoint.incrementAndGet() >= CHECKPOINT_THRESHOLD) {
                System.out.println("Checkpoint created at Seq: " + record.sequenceNumber);
                new Thread(() -> {
                    try { 
                    	createCheckpoint(); 
                    } 
                    catch (IOException e) { 
                    	e.printStackTrace(); 
                    }
                }).start();
                opsSinceLastCheckpoint.set(0);
            }
            
            if (entry == null || entry.isExpired()) {
                return null; 
            }
        } finally {
            writeLock.unlock();
        }
        return entry.value;
    }

    private void appendToLog(LogRecord record) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(walFile, true)) {
            byte[] data = record.serialize();
            
            if (shouldTornWrite) {
                // Writing only half the data and then crashing
                fos.write(data, 0, data.length / 2);
                fos.getFD().sync();
                System.err.println("CRITICAL: Torn write simulated. Crashing...");
                System.exit(1);
            }
            
            fos.write(data);
            
            // Forcing a disk write after the data has been written
            fos.getFD().sync();
        }
    }
    
    // Retaining last N log entries for GUI display on startup
    private final java.util.Deque<String> recentLogEntries = new java.util.concurrent.ConcurrentLinkedDeque<>();
    private static final int MAX_LOG_DISPLAY = 100;

    public void addLogEntry(String entry) {
        recentLogEntries.addFirst(entry);
        if (recentLogEntries.size() > MAX_LOG_DISPLAY) {
            recentLogEntries.pollLast();
        }
    }

    public java.util.Deque<String> getRecentLogEntries() { 
        return recentLogEntries; 
    }

    private final String snapshotPath = "snapshot.db";

    public void createCheckpoint() throws IOException {
    	// Waiting for all the embeddings to complete generation before snapshotting so that the vector index is consistent
        int waited = 0;
        while (pendingEmbeddings.get() > 0) {
            try {
                Thread.sleep(100);
                waited += 100;
                if (waited % 1000 == 0) {
                    System.out.println("Checkpoint waiting for " + pendingEmbeddings.get() + " pending embeddings...");
                }
                if (waited > 30000) {
                    //If it takes longer than 30 seconds, i continue with the checkpoint instead of waiting indefinitely
                    System.err.println("Checkpoint proceeding despite " + pendingEmbeddings.get() + " pending embeddings (timeout)");
                    break;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        writeLock.lock(); 
        try {
        	// Performing the new round of snapshots in a temp file instead of on the main snapshot file to prevent corrupting the old snapshot in the event of a crash
            File tempFile = new File("snapshot.db.tmp");
            
            try (DataOutputStream dos = new DataOutputStream(new FileOutputStream(tempFile))) {
                long snapSeq = currentSeq.get();
                dos.writeLong(snapSeq);
                
                dos.writeInt(kvStore.size());
                for (var entry : kvStore.entrySet()) {
                    String key = entry.getKey();
                    Entry data = entry.getValue();

                    dos.writeUTF(key);
                    dos.writeUTF(data.value);
                    dos.writeLong(data.expiryTime);
                }
                // Serializing the vector index into the same snapshot file
                vectorIndex.serialize(dos);
            }
            // Renaming the temp snapshot file with snapshot.db to replace it with the original snapshot file
            tempFile.renameTo(new File("snapshot.db"));
            System.out.println("Checkpoint complete at Seq: " + currentSeq.get());

            if (listener != null) {
                listener.onCheckpoint(currentSeq.get());
            }
            else {
            	pendingCheckpointSeq = currentSeq.get();
            }
//            else {
//            	System.out.println("Oops");
//            }
            
        } finally {
            writeLock.unlock();
        }
    }

    public void startTTLThread() {
        Thread ttlThread = new Thread(() -> {
            while (true) {
                try {
                	// Checking every 5 seconds if any TTL limits have been hit for any of the keys in the in-memory store
                    Thread.sleep(5000);
                    
                
                    for (var entry : kvStore.entrySet()) {
                        if (entry.getValue().isExpired()) {
                            String key = entry.getKey();
                            
                            // locking to ensure that the WAL and Map stay in sync
                            writeLock.lock();
                            try {
                                // Double-checking the expiration after acquiring the lock
                                if (kvStore.containsKey(key) && kvStore.get(key).isExpired()) {
                                    // Logging the deletion to WAL
                                    LogRecord record = new LogRecord();
                                    record.sequenceNumber = currentSeq.incrementAndGet();
                                    record.operation = LogRecord.OP_DELETE;
                                    record.key = key;
                                    
                                    appendToLog(record);
                                    
                                    // Remove it from in-memory store
                                    kvStore.remove(key);
                                    vectorIndex.remove(key);
                                    addLogEntry("Seq " + record.sequenceNumber + ": EXPIRE " + key);
                                 
                                    if (listener != null) {
                                        listener.onUpdate(key, null, record.sequenceNumber, "EXPIRE");
                                    }
                                    
                                    // Counting the TTL deletion as an operation and triggering the checkpoint creation if required
                                    if (opsSinceLastCheckpoint.incrementAndGet() >= CHECKPOINT_THRESHOLD) {
                                        System.out.println("Checkpoint triggered by TTL expiry at Seq: " + record.sequenceNumber);
                                        new Thread(() -> {
                                            try { 
                                            	createCheckpoint(); 
                                            }
                                            catch (IOException e) { 
                                            	e.printStackTrace(); 
                                            }
                                        }).start();
                                        opsSinceLastCheckpoint.set(0);
                                    }
                                    System.out.println("TTL: Expired and deleted key: " + key);
                                }
                            } finally {
                                writeLock.unlock();
                            }
                        }
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        });
        // Ensuring that the TTL thread closes when the server stops
        ttlThread.setDaemon(true);
        ttlThread.start();
    }
    
    public void createCheckpointIfNeeded() throws IOException {
        if (opsSinceLastCheckpoint.get() >= CHECKPOINT_THRESHOLD) {
            System.out.println("Post-recovery checkpoint triggered. " + opsSinceLastCheckpoint.get() + " uncheckpointed records.");
            createCheckpoint();
            opsSinceLastCheckpoint.set(0);
        }
    }
    
    public java.util.Map<String, Entry> getInternalMap() { 
    	return kvStore;
    }
}