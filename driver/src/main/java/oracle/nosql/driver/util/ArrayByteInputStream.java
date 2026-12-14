/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver.util;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;

public final class ArrayByteInputStream extends DataInputStream
    implements ByteInputStream {

    private static final class Buffer extends ByteArrayInputStream {
        Buffer(byte[] bytes) { super(bytes); }

        void seek(int offset) {
            if (offset < 0 || offset > count) {
                throw new IllegalArgumentException("Invalid offset: " + offset);
            }
            pos = offset;
        }
    }

    private final Buffer buffer;
    private final byte[] bytes;

    public ArrayByteInputStream(byte[] bytes) {
        super(new Buffer(bytes));
        this.buffer = (Buffer) in;
        this.bytes = bytes;
    }

    public int getOffset() { return bytes.length - buffer.available(); }
    public boolean isDirect() { return false; }
    public byte[] array() { return bytes; }
    public void setOffset(int offset) { buffer.seek(offset); }
    public void skip(int count) {
        ensureCapacity(count);
        buffer.skip(count);
    }
    public void ensureCapacity(int count) {
        if (count < 0 || count > buffer.available()) {
            throw new IllegalArgumentException("Invalid read length: " + count);
        }
    }
    public void close() {}
}
