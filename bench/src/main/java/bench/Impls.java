package bench;

import sun.misc.Unsafe;

import java.lang.reflect.Field;
import java.nio.ByteOrder;
import java.util.Arrays;

/** The candidate implementations, copied from Flink where noted. */
final class Impls {

    /** SqlFunctionUtils.byteArrayCompare on master. */
    static int loop(byte[] array1, byte[] array2) {
        for (int i = 0, j = 0; i < array1.length && j < array2.length; i++, j++) {
            int a = (array1[i] & 0xff);
            int b = (array2[j] & 0xff);
            if (a != b) {
                return a - b;
            }
        }
        return array1.length - array2.length;
    }

    /** The proposed change. */
    static int compareUnsigned(byte[] array1, byte[] array2) {
        return Arrays.compareUnsigned(array1, array2);
    }

    /** Byte loop below one word, compareUnsigned from there. */
    static int hybrid(byte[] array1, byte[] array2) {
        if (array1.length < 8 || array2.length < 8) {
            return loop(array1, array2);
        }
        return Arrays.compareUnsigned(array1, array2);
    }

    /** Equality only, for the = and <> operators. */
    static boolean equals(byte[] array1, byte[] array2) {
        return Arrays.equals(array1, array2);
    }

    private static final Unsafe UNSAFE;

    static {
        try {
            Field f = Unsafe.class.getDeclaredField("theUnsafe");
            f.setAccessible(true);
            UNSAFE = (Unsafe) f.get(null);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static final int BYTE_ARRAY_BASE_OFFSET = UNSAFE.arrayBaseOffset(byte[].class);
    private static final boolean LITTLE_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN;
    private static final int LONG_BYTES = 8;

    /** SortUtil.compareBinary(byte[], byte[]) on master, the in-tree alternative. */
    static int sortUtil(byte[] a, byte[] b) {
        return sortUtil(a, 0, a.length, b, 0, b.length);
    }

    private static int sortUtil(
            byte[] buffer1, int offset1, int length1, byte[] buffer2, int offset2, int length2) {
        if (buffer1 == buffer2 && offset1 == offset2 && length1 == length2) {
            return 0;
        }
        int minLength = Math.min(length1, length2);
        int minWords = minLength / LONG_BYTES;
        int offset1Adj = offset1 + BYTE_ARRAY_BASE_OFFSET;
        int offset2Adj = offset2 + BYTE_ARRAY_BASE_OFFSET;
        for (int i = 0; i < minWords * LONG_BYTES; i += LONG_BYTES) {
            long lw = UNSAFE.getLong(buffer1, offset1Adj + (long) i);
            long rw = UNSAFE.getLong(buffer2, offset2Adj + (long) i);
            long diff = lw ^ rw;
            if (diff != 0) {
                if (!LITTLE_ENDIAN) {
                    return (lw + Long.MIN_VALUE) < (rw + Long.MIN_VALUE) ? -1 : 1;
                }
                int n = 0;
                int y;
                int x = (int) diff;
                if (x == 0) {
                    x = (int) (diff >>> 32);
                    n = 32;
                }
                y = x << 16;
                if (y == 0) {
                    n += 16;
                } else {
                    x = y;
                }
                y = x << 8;
                if (y == 0) {
                    n += 8;
                }
                return (int) (((lw >>> n) & 0xFFL) - ((rw >>> n) & 0xFFL));
            }
        }
        for (int i = minWords * LONG_BYTES; i < minLength; i++) {
            int result = (buffer1[offset1 + i] & 0xff) - (buffer2[offset2 + i] & 0xff);
            if (result != 0) {
                return result;
            }
        }
        return length1 - length2;
    }

    private Impls() {}
}
