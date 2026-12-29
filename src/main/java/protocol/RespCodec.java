package protocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * Shared RESP (Redis Serialization Protocol) wire codec.
 *
 * Centralizes RESP array encoding, command parsing, line reading, and RDB bulk-payload
 * consumption in one place (SRP & DRY) so client connections, master propagation streams,
 * and replica broadcasting all follow the exact same protocol rules.
 */
public final class RespCodec {

    private static final byte[] CRLF = "\r\n".getBytes(StandardCharsets.US_ASCII);
    // Fixed scratch buffer for draining an RDB snapshot in O(1) memory regardless of size.
    private static final int RDB_SKIP_BUFFER_SIZE = 8192;

    private RespCodec() {
        // Utility class; never instantiated.
    }

    /**
     * Encodes a command and its arguments as a RESP array of bulk strings:
     * "*<count>\r\n$<utf8-byte-length>\r\n<part>\r\n...".
     * Byte lengths are computed in UTF-8, not Java char count, as required by RESP.
     */
    public static byte[] encodeArray(String... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        byte[] header = ("*" + parts.length).getBytes(StandardCharsets.US_ASCII);
        out.writeBytes(header);
        out.writeBytes(CRLF);

        for (String part : parts) {
            byte[] payload = part.getBytes(StandardCharsets.UTF_8);
            out.writeBytes(("$" + payload.length).getBytes(StandardCharsets.US_ASCII));
            out.writeBytes(CRLF);
            out.writeBytes(payload);
            out.writeBytes(CRLF);
        }
        return out.toByteArray();
    }

    /**
     * Consumes the RDB snapshot sent by the master immediately after "+FULLRESYNC":
     * "$<byte-length>\r\n<raw binary bytes>".
     *
     * Unlike a standard RESP bulk string, an RDB transfer has NO trailing "\r\n" after the binary
     * body. Stopping right after the exact byte count leaves the stream positioned at the first
     * byte of the first propagated command (even if it arrived in the same TCP segment).
     */
    public static void skipRdbSnapshot(InputStream in) throws IOException {
        String header = readLine(in);
        if (header == null || !header.startsWith("$")) {
            throw new IOException("Protocol error: expected RDB bulk length header, got: " + header);
        }
        long remaining = parseNonNegativeLong(header.substring(1), "RDB length");
        byte[] scratch = new byte[RDB_SKIP_BUFFER_SIZE];
        while (remaining > 0) {
            int toRead = (int) Math.min(scratch.length, remaining);
            int bytesRead = in.read(scratch, 0, toRead);
            if (bytesRead == -1) {
                throw new IOException("Protocol error: truncated RDB snapshot (" + remaining + " bytes remaining)");
            }
            remaining -= bytesRead;
        }
    }

    /**
     * Reads exactly one RESP array (or inline) command from a buffered stream, regardless of how
     * TCP segments were split or coalesced (partial reads or multiple commands per read).
     *
     * @return parsed command tokens, or null on clean end-of-stream
     */
    public static String[] readCommand(InputStream in) throws IOException {
        String line = readLine(in);
        while (line != null && line.isEmpty()) {
            line = readLine(in); // skip blank lines between commands
        }
        if (line == null) return null;

        if (line.startsWith("*")) {
            int numElements = (int) parseNonNegativeLong(line.substring(1), "array length");
            String[] tokens = new String[numElements];
            for (int i = 0; i < numElements; i++) {
                String header = readLine(in);
                if (header == null || !header.startsWith("$")) {
                    throw new IOException("Protocol error: expected bulk string header, got: " + header);
                }
                int length = (int) parseNonNegativeLong(header.substring(1), "bulk string length");
                byte[] data = in.readNBytes(length);
                if (data.length < length || in.read() != '\r' || in.read() != '\n') {
                    throw new IOException("Protocol error: truncated bulk string");
                }
                tokens[i] = new String(data, StandardCharsets.UTF_8);
            }
            return tokens;
        }

        // Inline command fallback, e.g. "PING"
        return line.trim().split("\\s+");
    }

    /**
     * Reads up to the next '\n' and strips any trailing '\r'. Returns null at end of stream.
     * Operates on raw bytes so it never pre-buffers characters across binary boundaries (e.g. RDB).
     */
    public static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                byte[] bytes = line.toByteArray();
                int end = bytes.length > 0 && bytes[bytes.length - 1] == '\r' ? bytes.length - 1 : bytes.length;
                return new String(bytes, 0, end, StandardCharsets.UTF_8);
            }
            line.write(b);
        }
        return line.size() == 0 ? null : line.toString(StandardCharsets.UTF_8);
    }

    private static long parseNonNegativeLong(String raw, String fieldName) throws IOException {
        try {
            long value = Long.parseLong(raw);
            if (value < 0) {
                throw new IOException("Protocol error: negative " + fieldName + ": " + value);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IOException("Protocol error: invalid " + fieldName + ": " + raw, e);
        }
    }
}
