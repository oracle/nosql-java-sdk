/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

/** Mutable, case-insensitive HTTP fields supplied to authorization providers. */
public final class HttpHeaders implements Iterable<Map.Entry<String, String>> {
    private final List<Map.Entry<String, String>> fields = new ArrayList<>();

    public HttpHeaders add(String name, String value) {
        fields.add(Map.entry(name, value));
        return this;
    }

    public HttpHeaders set(String name, String value) {
        fields.removeIf(entry -> entry.getKey().equalsIgnoreCase(name));
        return add(name, value);
    }

    public String get(String name) {
        for (var entry : fields) {
            if (entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        return null;
    }

    public boolean isEmpty() { return fields.isEmpty(); }
    public Iterator<Map.Entry<String, String>> iterator() {
        return fields.iterator();
    }

    public static HttpHeaders from(java.net.http.HttpHeaders headers) {
        var result = new HttpHeaders();
        headers.map().forEach((name, values) ->
            values.forEach(value -> result.add(name, value)));
        return result;
    }

    @Override
    public String toString() {
        var text = new StringJoiner(", ", "[", "]");
        for (var field : fields) {
            text.add(field.getKey() + ": " + field.getValue());
        }
        return text.toString();
    }
}
