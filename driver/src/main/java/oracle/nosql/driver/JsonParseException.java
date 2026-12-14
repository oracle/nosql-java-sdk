/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver;

import java.io.IOException;

/**
 * An exception indicating a problem parsing JSON. This exception encapsulates
 * both illegal JSON as well as {@link IOException} errors during parsing. If
 * available the location in the JSON document is provided.
 */
public class JsonParseException extends NoSQLException {

    /** Position of a parsed token. Byte offsets are available for byte streams. */
    public record Location(int line, int column, long byteOffset)
        implements java.io.Serializable {
        public int getLineNr() { return line; }
        public int getColumnNr() { return column; }
        public long getByteOffset() { return byteOffset; }
    }

    private static final long serialVersionUID = 1L;

    /**
     * @hidden
     */
    private Location location;

    /**
     * internal use only
     * @param msg the exception message
     * @hidden
     */
    public JsonParseException(String msg) {
        super(msg);
    }

    /**
     * internal use only
     * @param msg the exception message
     * @param location the exception location in the input
     * @hidden
     */
    public JsonParseException(String msg, Location location) {
        super(msg);
        this.location = location;
    }

    /**
     * Returns the column number of the error within a line if available,
     * otherwise a negative number is returned.
     *
     * @return the column, or -1
     */
    public int getColumn() {
        if (location != null) {
            return location.column();
        }
        return -1;
    }

    /**
     * Returns the line number of the error within a line if available, otherwise a
     * negative number is returned.
     *
     * @return the line, or -1
     */
    public int getLine() {
        if (location != null) {
            return location.line();
        }
        return -1;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(getMessage()).append(" at line ");
        sb.append(lineToString()).append(", column ");
        sb.append(columnToString());
        return sb.toString();
    }

    /**
     * Internal use only
     * @return the location of the exception in the input
     * @hidden
     */
    public Location getLocation() {
        return location;
    }

    private String lineToString() {
        return (getLine() >= 0 ? Integer.toString(getLine()) : "n/a");
    }

    private String columnToString() {
        return (getColumn() >= 0 ? Integer.toString(getColumn()) : "n/a");
    }
}
