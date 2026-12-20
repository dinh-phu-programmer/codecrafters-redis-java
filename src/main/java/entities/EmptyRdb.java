package entities;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/**
 * The snapshot a master sends a replica right after "+FULLRESYNC". Our master's dataset is
 * assumed empty for now, so one hardcoded empty RDB file is enough.
 *
 * Single responsibility: owns the RDB bytes and their wire framing, so Redis.java doesn't
 * need to know the format. Immutable and built once at class load, so every PSYNC just
 * writes the same pre-built array: no per-request allocation, no locks, thread-safe.
 */
public final class EmptyRdb {

    // Standard empty RDB (88 bytes): "REDIS0011" header, a few metadata fields, EOF marker
    // 0xFF and an 8-byte checksum. Hex is used because it is easy to verify against the docs.
    private static final String HEX =
            "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040"
          + "fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000ff"
          + "f06e3bfec0ff5aa2";

    /**
     * Wire format: "$<length>\r\n<binary contents>". Like a bulk string but WITHOUT the
     * trailing "\r\n" (a replica would read it as the start of the next command).
     * Header and body are joined once here, so sending it is a single write.
     */
    private static final byte[] PAYLOAD = frame(HexFormat.of().parseHex(HEX));

    private EmptyRdb() {
        // utility holder, never instantiated
    }

    /** The ready-to-send framed bytes. Callers must not modify the returned array. */
    public static byte[] payload() {
        return PAYLOAD;
    }

    private static byte[] frame(byte[] rdb) {
        byte[] header = ("$" + rdb.length + "\r\n").getBytes(StandardCharsets.US_ASCII);
        byte[] framed = new byte[header.length + rdb.length];
        System.arraycopy(header, 0, framed, 0, header.length);
        System.arraycopy(rdb, 0, framed, header.length, rdb.length);
        return framed;
    }
}
