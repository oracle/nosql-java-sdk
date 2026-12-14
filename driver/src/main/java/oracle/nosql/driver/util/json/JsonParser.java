/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl/
 */
package oracle.nosql.driver.util.json;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PushbackInputStream;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.regex.Pattern;

import oracle.nosql.driver.JsonParseException.Location;
import oracle.nosql.driver.values.JsonOptions;

/** Streaming tokenizer shared by JSON values, NSON serialization and IAM. */
public final class JsonParser implements Closeable {
    public enum Token {
        START_OBJECT, END_OBJECT, START_ARRAY, END_ARRAY, FIELD_NAME,
        VALUE_STRING, VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT,
        VALUE_NULL, VALUE_TRUE, VALUE_FALSE
    }

    public enum NumberType { INT, LONG, BIG_INTEGER, DOUBLE }

    public static final class SyntaxException extends IOException {
        private static final long serialVersionUID = 1L;
        SyntaxException(String message) { super(message); }
    }

    private static final Pattern NUMBER =
        Pattern.compile("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?");
    private static final int UNREAD = -2;
    private static final int MAX_DEPTH = 500;
    private static final int MAX_STRING = 20_000_000;
    private static final int MAX_NUMBER = 1000;

    private static final class Container {
        final boolean object;
        boolean first = true;
        boolean valueAfterName;
        String name;

        Container(boolean object) { this.object = object; }
    }

    private final ArrayDeque<Container> stack = new ArrayDeque<>();
    private final JsonOptions options;
    private final Reader input;
    private Charset encoding;
    private long byteOffset;
    private int line = 1;
    private int column = 1;
    private int next = UNREAD;
    private boolean closed;
    private boolean previousCR;
    private Token token;
    private String text;

    public JsonParser(String json, JsonOptions options) {
        this(new StringReader(json), options);
    }

    public JsonParser(Reader input, JsonOptions options) {
        this.input = new BufferedReader(input);
        this.options = options == null ? new JsonOptions() : options;
    }

    public JsonParser(InputStream stream, JsonOptions options) throws IOException {
        var input = new PushbackInputStream(stream, 4);
        byte[] prefix = input.readNBytes(4);
        encoding = StandardCharsets.UTF_8;
        int skip = 0;
        if (prefix.length == 4 && prefix[0] == 0 && prefix[1] == 0) {
            encoding = StandardCharsets.UTF_32BE;
            if (prefix[2] == -2 && prefix[3] == -1) skip = 4;
        } else if (prefix.length == 4 && prefix[2] == 0 && prefix[3] == 0) {
            encoding = StandardCharsets.UTF_32LE;
            if (prefix[0] == -1 && prefix[1] == -2) skip = 4;
        } else if (prefix.length >= 2 && (prefix[0] == 0 || prefix[0] == -2 && prefix[1] == -1)) {
            encoding = StandardCharsets.UTF_16BE;
            if (prefix[0] == -2) skip = 2;
        } else if (prefix.length >= 2 && (prefix[1] == 0 || prefix[0] == -1 && prefix[1] == -2)) {
            encoding = StandardCharsets.UTF_16LE;
            if (prefix[0] == -1) skip = 2;
        } else if (prefix.length >= 3 && prefix[0] == -17 && prefix[1] == -69 && prefix[2] == -65) {
            skip = 3;
        }
        input.unread(prefix, skip, prefix.length - skip);
        byteOffset = skip;
        this.input = new BufferedReader(
            new InputStreamReader(input, encoding.newDecoder()));
        this.options = options == null ? new JsonOptions() : options;
    }

    private int peek() throws IOException {
        if (next == UNREAD) next = input.read();
        return next;
    }

    private int read() throws IOException {
        int ch = peek();
        next = UNREAD;
        if (ch < 0) return ch;
        if (ch == '\r' || ch == '\n') {
            if (ch == '\r' || !previousCR) line++;
            column = 1;
        } else {
            column++;
        }
        previousCR = ch == '\r';
        if (encoding == StandardCharsets.UTF_8) {
            if (!Character.isLowSurrogate((char) ch)) {
                byteOffset += ch < 128 ? 1 : ch < 2048 ? 2 :
                    Character.isHighSurrogate((char) ch) ? 4 : 3;
            }
        } else if (encoding == StandardCharsets.UTF_16LE || encoding == StandardCharsets.UTF_16BE) {
            byteOffset += 2;
        } else if (encoding != null && !Character.isLowSurrogate((char) ch)) {
            byteOffset += 4;
        }
        return ch;
    }

    private void whitespace() throws IOException {
        while (true) {
            int ch = peek();
            if (ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n') {
                read();
            } else if (ch == '/' && options.getAllowComments()) {
                read();
                int kind = read();
                if (kind == '/') {
                    while (peek() >= 0 && peek() != '\n' && peek() != '\r') read();
                } else if (kind == '*') {
                    int previous = 0;
                    do {
                        ch = read();
                        if (ch < 0) throw new EOFException("Unterminated comment");
                        if (previous == '*' && ch == '/') break;
                        previous = ch;
                    } while (true);
                } else {
                    throw new SyntaxException("Invalid comment");
                }
            } else {
                return;
            }
        }
    }

    public Token nextToken() throws IOException {
        if (closed) return null;
        whitespace();
        int ch = peek();
        Container container = stack.peek();
        if (container == null && ch < 0) {
            close();
            return token = null;
        }
        if (container != null && !container.valueAfterName) {
            if (ch == (container.object ? '}' : ']')) {
                read();
                stack.pop();
                return token = container.object ? Token.END_OBJECT : Token.END_ARRAY;
            }
            if (!container.first) {
                expect(',');
                whitespace();
            }
            container.first = false;
            if (container.object) {
                container.name = string(read());
                whitespace();
                expect(':');
                container.valueAfterName = true;
                text = container.name;
                return token = Token.FIELD_NAME;
            }
        }
        if (container != null) container.valueAfterName = false;
        ch = read();
        if (ch < 0) throw new EOFException("Missing value");
        if (ch == '{' || ch == '[') {
            if (stack.size() >= MAX_DEPTH) throw new SyntaxException("JSON nesting limit exceeded");
            stack.push(new Container(ch == '{'));
            text = Character.toString(ch);
            return token = ch == '{' ? Token.START_OBJECT : Token.START_ARRAY;
        }
        if (ch == '"' || ch == '\'') {
            text = string(ch);
            return token = Token.VALUE_STRING;
        }
        var word = new StringBuilder().append((char) ch);
        while (isWord(peek())) {
            if (word.length() >= MAX_NUMBER) throw new SyntaxException("JSON token too long");
            word.append((char) read());
        }
        text = word.toString();
        return token = switch (text) {
            case "true" -> Token.VALUE_TRUE;
            case "false" -> Token.VALUE_FALSE;
            case "null" -> Token.VALUE_NULL;
            case "NaN", "Infinity", "-Infinity", "+Infinity" -> {
                if (!options.getAllowNonNumericNumbers()) throw new SyntaxException("Non-finite number");
                yield Token.VALUE_NUMBER_FLOAT;
            }
            default -> {
                if (!NUMBER.matcher(text).matches()) throw new SyntaxException("Invalid JSON value");
                yield text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0 ?
                    Token.VALUE_NUMBER_FLOAT : Token.VALUE_NUMBER_INT;
            }
        };
    }

    private static boolean isWord(int ch) {
        return ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'z' ||
            ch >= 'A' && ch <= 'Z' || ch == '.' || ch == '-' || ch == '+';
    }

    private void expect(char expected) throws IOException {
        int ch = read();
        if (ch < 0) throw new EOFException("Expected " + expected);
        if (ch != expected) throw new SyntaxException("Expected " + expected);
    }

    private String string(int quote) throws IOException {
        if (quote != '"' && !(quote == '\'' && options.getAllowSingleQuotes())) {
            throw new SyntaxException("Expected quoted string");
        }
        var value = new StringBuilder();
        while (true) {
            int ch = read();
            if (ch == quote) return value.toString();
            if (ch < 0) throw new EOFException("Unterminated string");
            if (ch < 32) throw new SyntaxException("Control character in string");
            if (ch == '\\') {
                int escape = read();
                ch = switch (escape) {
                    case '"', '/', '\\' -> escape;
                    case 'b' -> '\b';
                    case 'f' -> '\f';
                    case 'n' -> '\n';
                    case 'r' -> '\r';
                    case 't' -> '\t';
                    case '\'' -> {
                        if (!options.getAllowSingleQuotes()) throw new SyntaxException("Invalid escape");
                        yield '\'';
                    }
                    case 'u' -> unicodeEscape();
                    default -> throw new SyntaxException("Invalid escape");
                };
            }
            if (value.length() >= MAX_STRING) throw new SyntaxException("String too long");
            value.append((char) ch);
        }
    }

    private int unicodeEscape() throws IOException {
        int code = 0;
        for (int i = 0; i < 4; i++) {
            int ch = read();
            int digit = Character.digit(ch, 16);
            if (ch > 127 || digit < 0) throw new SyntaxException("Invalid Unicode escape");
            code = code * 16 + digit;
        }
        return code;
    }

    public Token currentToken() { return token; }
    public String currentName() { return stack.isEmpty() ? null : stack.peek().name; }
    public String getText() { return text; }
    public BigDecimal getDecimalValue() { return new BigDecimal(text); }
    public double getDoubleValue() { return Double.parseDouble(text); }
    public long getLongValue() { return Long.parseLong(text); }
    public int getIntValue() { return Integer.parseInt(text); }
    public NumberType getNumberType() {
        if (token == Token.VALUE_NUMBER_FLOAT) return NumberType.DOUBLE;
        int bits = new BigInteger(text).bitLength();
        return bits < 32 ? NumberType.INT : bits < 64 ? NumberType.LONG : NumberType.BIG_INTEGER;
    }
    public Location currentLocation() {
        return new Location(line, column, encoding == null ? -1 : byteOffset);
    }
    public boolean isClosed() { return closed; }
    public void close() throws IOException {
        closed = true;
        input.close();
    }
}
