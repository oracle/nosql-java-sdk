/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver.util;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

public final class ArrayByteOutputStream extends DataOutputStream
    implements ByteOutputStream {

    private static final class Buffer extends ByteArrayOutputStream {
        byte[] array() { return buf; }

        void reserve(int additional) {
            if (additional < 0) {
                throw new IllegalArgumentException("Negative length");
            }
            int required = Math.addExact(count, additional);
            if (required > buf.length) {
                buf = Arrays.copyOf(buf, Math.max(required, buf.length * 2));
            }
        }

        void seek(int index) {
            Objects.checkFromIndexSize(index, 0, buf.length);
            count = index;
        }
    }

    private final Buffer buffer;

    public ArrayByteOutputStream() {
        super(new Buffer());
        buffer = (Buffer) out;
    }

    public byte[] toByteArray() { return buffer.toByteArray(); }
    public int getOffset() { return buffer.size(); }
    public boolean isDirect() { return false; }
    public byte[] array() { return buffer.array(); }
    public void setWriteIndex(int index) { buffer.seek(index); }
    public void ensureCapacity(int count) { buffer.reserve(count); }
    public void skip(int count) {
        ensureCapacity(count);
        setWriteIndex(getOffset() + count);
    }
    public void writeIntAtOffset(int offset, int value) {
        Objects.checkFromIndexSize(offset, Integer.BYTES, getOffset());
        ByteBuffer.wrap(array()).putInt(offset, value);
    }
    public void writeBooleanAtOffset(int offset, boolean value) {
        Objects.checkIndex(offset, getOffset());
        array()[offset] = (byte) (value ? 1 : 0);
    }
    public void writeArrayAtOffset(int offset, byte[] value) {
        Objects.checkFromIndexSize(offset, value.length, getOffset());
        System.arraycopy(value, 0, array(), offset, value.length);
    }
    public void close() {}
}
