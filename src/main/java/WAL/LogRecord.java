package WAL;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

public class LogRecord {
    public static final byte OP_PUT = 1;
    public static final byte OP_DELETE = 2;
    public long expiryTime;

    public long sequenceNumber;
    public byte operation;
    public String key;
    public String value;
    public long checksum;

    // Serializing the record into a byte array
    public byte[] serialize() {
        byte[] keyBytes = key.getBytes();
        byte[] valBytes = (value == null) ? new byte[0] : value.getBytes();
        
        // Size of the record would be in total: comprising of the following 
        // 8 bytes for seq number, 1 byte for operation , 8 bytes for expiry TTL duration, 4 bytes for key length, 4 bytes for the actual key, 4 bytes for the value length and 8 bytes for the actual value
        int size = 8 + 1 + 8 + 4 + keyBytes.length + 4 + valBytes.length + 8;
        ByteBuffer buffer = ByteBuffer.allocate(size);
        
        buffer.putLong(sequenceNumber);
        buffer.put(operation);
        buffer.putLong(expiryTime);
        buffer.putInt(keyBytes.length);
        buffer.put(keyBytes);
        buffer.putInt(valBytes.length);
        buffer.put(valBytes);
        
        // Calculating checksum of the everything written so far
        CRC32 crc = new CRC32();
        crc.update(buffer.array(), 0, size - 8);
        long computedCrc = crc.getValue();
        
        buffer.putLong(computedCrc);
        return buffer.array();
    }
}