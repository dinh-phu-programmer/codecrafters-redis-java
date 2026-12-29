package protocol;

/**
 * Stateless, thread-safe RESP2 wire-protocol encoding utilities.
 *
 * Separates wire encoding from registry/command logic (SRP) and will be reused by
 * other components (DRY) to avoid throwaway byte[] and String allocations.
 */
public final class RespCodec {

    private RespCodec() {
    }

    /**
     * Computes the exact UTF-8 encoded byte length of {@code value} without allocating a byte[].
     * Matches {@code value.getBytes(StandardCharsets.UTF_8).length} for all inputs, including
     * surrogate pairs (4 bytes) and unpaired surrogates ('?', 1 byte).
     */
    public static int utf8Length(String value) {
        int len = value.length();
        int bytes = 0;
        for (int i = 0; i < len; i++) {
            char c = value.charAt(i);
            if (c < 0x80) {
                bytes++;
            } else if (c < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(c)) {
                if (i + 1 < len && Character.isLowSurrogate(value.charAt(i + 1))) {
                    bytes += 4;
                    i++;
                } else {
                    bytes++;
                }
            } else if (Character.isLowSurrogate(c)) {
                bytes++;
            } else {
                bytes += 3;
            }
        }
        return bytes;
    }

    /**
     * Encodes a command as a RESP bulk-string array into a single exact-sized byte[].
     *
     * Two-pass design:
     * 1) Compute exact UTF-8 byte lengths for each argument and total frame size (0 allocations
     *    besides the small int[] for argument lengths).
     * 2) Write headers and UTF-8 bytes directly into the final byte[] without ByteArrayOutputStream
     *    resizing/copying or per-argument byte[] allocations.
     */
    public static byte[] encodeCommand(String... args) {
        int[] argByteLens = new int[args.length];
        int totalLen = 1 + unsignedDecimalLength(args.length) + 2; // "*" + count + "\r\n"
        for (int i = 0; i < args.length; i++) {
            int byteLen = utf8Length(args[i]);
            argByteLens[i] = byteLen;
            totalLen += 1 + unsignedDecimalLength(byteLen) + 2 + byteLen + 2; // "$" + len + "\r\n" + data + "\r\n"
        }

        byte[] out = new byte[totalLen];
        int pos = 0;
        out[pos++] = '*';
        pos = writeUnsignedDecimal(out, pos, args.length);
        out[pos++] = '\r';
        out[pos++] = '\n';

        for (int i = 0; i < args.length; i++) {
            int byteLen = argByteLens[i];
            out[pos++] = '$';
            pos = writeUnsignedDecimal(out, pos, byteLen);
            out[pos++] = '\r';
            out[pos++] = '\n';
            pos = writeUtf8(out, pos, args[i], byteLen);
            out[pos++] = '\r';
            out[pos++] = '\n';
        }
        return out;
    }

    private static int writeUtf8(byte[] dest, int pos, String s, int knownByteLen) {
        int charLen = s.length();
        // Fast path: when UTF-8 byte length equals UTF-16 char length, all chars are pure ASCII (< 0x80).
        if (knownByteLen == charLen) {
            for (int i = 0; i < charLen; i++) {
                dest[pos++] = (byte) s.charAt(i);
            }
            return pos;
        }
        // Non-ASCII path: encode UTF-8 directly into dest without allocating a temporary byte[].
        for (int i = 0; i < charLen; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                dest[pos++] = (byte) c;
            } else if (c < 0x800) {
                dest[pos++] = (byte) (0xC0 | (c >> 6));
                dest[pos++] = (byte) (0x80 | (c & 0x3F));
            } else if (Character.isHighSurrogate(c)) {
                if (i + 1 < charLen && Character.isLowSurrogate(s.charAt(i + 1))) {
                    int cp = Character.toCodePoint(c, s.charAt(++i));
                    dest[pos++] = (byte) (0xF0 | (cp >> 18));
                    dest[pos++] = (byte) (0x80 | ((cp >> 12) & 0x3F));
                    dest[pos++] = (byte) (0x80 | ((cp >> 6) & 0x3F));
                    dest[pos++] = (byte) (0x80 | (cp & 0x3F));
                } else {
                    dest[pos++] = '?';
                }
            } else if (Character.isLowSurrogate(c)) {
                dest[pos++] = '?';
            } else {
                dest[pos++] = (byte) (0xE0 | (c >> 12));
                dest[pos++] = (byte) (0x80 | ((c >> 6) & 0x3F));
                dest[pos++] = (byte) (0x80 | (c & 0x3F));
            }
        }
        return pos;
    }

    private static int unsignedDecimalLength(int n) {
        int digits = 1;
        while (n >= 10) {
            n /= 10;
            digits++;
        }
        return digits;
    }

    private static int writeUnsignedDecimal(byte[] dest, int pos, int n) {
        int len = unsignedDecimalLength(n);
        int end = pos + len;
        for (int i = end - 1; i >= pos; i--) {
            dest[i] = (byte) ('0' + (n % 10));
            n /= 10;
        }
        return end;
    }
}
