/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;

import oracle.nosql.driver.ops.AddReplicaRequest;
import oracle.nosql.driver.ops.DropReplicaRequest;
import oracle.nosql.driver.ops.PreparedStatement;
import oracle.nosql.driver.ops.PutRequest;
import oracle.nosql.driver.ops.QueryRequest;
import oracle.nosql.driver.ops.SystemRequest;
import oracle.nosql.driver.ops.SystemResult;
import oracle.nosql.driver.query.QueryDriver;

import org.junit.jupiter.api.Test;

public class RequestTest {

    @Test
    public void testQueryRequestCopyPreservesDurability() {
        QueryRequest request = new QueryRequest()
            .setDurability(Durability.COMMIT_SYNC);

        assertEquals(Durability.COMMIT_SYNC,
                     request.copyInternal().getDurability());
        assertEquals(Durability.COMMIT_SYNC,
                     request.copy().getDurability());
    }

    @Test
    public void testPutTransportRetryRequiresExplicitOptIn() {
        PutRequest request = new PutRequest();
        assertFalse(request.shouldRetry());
        assertFalse(request.setReturnRow(true).shouldRetry());
        assertTrue(request.setIsIdempotent(true).shouldRetry());
        assertFalse(request.setIsIdempotent(false).shouldRetry());
        assertFalse(request.setOption(PutRequest.Option.IfPresent).shouldRetry());
        assertFalse(request.setOption(PutRequest.Option.IfAbsent).shouldRetry());
        assertFalse(request.setOption(null).shouldRetry());
        assertFalse(request.setMatchVersion(Version.createVersion(new byte[]{1}))
                          .shouldRetry());
    }

    @Test
    public void testQueryRetryOptInIsCopied() {
        QueryRequest request = new QueryRequest();
        assertFalse(request.shouldRetry());
        request.setIsIdempotent(true);
        assertTrue(request.shouldRetry());
        assertTrue(request.copy().shouldRetry());
        assertTrue(request.copyInternal().shouldRetry());
        assertFalse(request.setIsIdempotent(false).shouldRetry());
    }

    @Test
    public void testQueryRetryUsesPreparedOperation() {
        String select = "select * from t";
        QueryRequest read = new QueryRequest().setStatement(select);
        assertFalse(read.shouldRetry());
        read.setPreparedStatement(preparedStatement(select, (byte)5));
        assertTrue(read.shouldRetry());
        assertTrue(read.copyInternal().shouldRetry());

        String update = "update t set n = n + 1 where id = 1";
        QueryRequest write = new QueryRequest().setStatement(update);
        assertFalse(write.shouldRetry());
        write.setPreparedStatement(preparedStatement(update, (byte)6));
        assertFalse(write.shouldRetry());
        assertTrue(write.setIsIdempotent(true).shouldRetry());
    }

    @Test
    public void testReplicaRequestsDoNotRetryWithoutIdempotencyToken() {
        RetryHandler handler = new DefaultRetryHandler(10, 0);
        RetryableException retryable = new SystemException("retryable");

        AddReplicaRequest addReplica = new AddReplicaRequest();
        assertFalse(addReplica.shouldRetry());
        assertFalse(handler.doRetry(addReplica, 0, retryable));

        DropReplicaRequest dropReplica = new DropReplicaRequest();
        assertFalse(dropReplica.shouldRetry());
        assertFalse(handler.doRetry(dropReplica, 0, retryable));
    }

    @Test
    public void testSystemRequestAndResultToStringRedactPasswords() {
        final String secret = "ChrisToph \"_12&%";
        final String statement =
            "CREATE USER u IDENTIFIED BY '" + secret + "'";
        final String redactedStatement =
            "CREATE USER u IDENTIFIED BY <redacted>";

        SystemRequest request =
            new SystemRequest().setStatement(statement.toCharArray());
        assertTrue(request.toString().contains(redactedStatement));
        assertFalse(request.toString().contains(secret));

        SystemResult result = new SystemResult()
            .setStatement(statement)
            .setResultString("completed: " + statement)
            .setState(SystemResult.State.COMPLETE);
        String resultString = result.toString();
        assertTrue(resultString.contains(redactedStatement));
        assertFalse(resultString.contains(secret));

        assertEquals(statement, result.getStatement());
        assertEquals("completed: " + statement, result.getResultString());
    }

    @Test
    public void testSystemToStringPreservesNonSensitiveStatements() {
        final String statement = "CREATE NAMESPACE mynamespace";

        SystemRequest request =
            new SystemRequest().setStatement(statement.toCharArray());
        assertTrue(request.toString().contains(statement));

        SystemResult result = new SystemResult()
            .setStatement(statement)
            .setResultString("created namespace")
            .setState(SystemResult.State.COMPLETE);
        assertTrue(result.toString().contains(statement));
        assertTrue(result.toString().contains("created namespace"));
    }

    @Test
    public void testPreparedStatementDoesNotExposeMutableProxyBytes() {
        ArrayList<byte[]> proxyStatements = new ArrayList<byte[]>();
        byte[] proxyStatement = new byte[] {1, 2, 3};
        proxyStatements.add(proxyStatement);
        ArrayList<String> namespaces = new ArrayList<String>();
        namespaces.add("ns");
        ArrayList<String> tableNames = new ArrayList<String>();
        tableNames.add("table");

        PreparedStatement prepared = new PreparedStatement(
            "select * from table",
            null,
            null,
            proxyStatements,
            null,
            0,
            0,
            null,
            namespaces,
            tableNames,
            (byte)5,
            0,
            null);

        proxyStatement[0] = 9;
        proxyStatements.set(0, new byte[] {9, 9, 9});
        assertEquals(1, prepared.getProxyStatement(0)[0]);

        byte[] returned = prepared.getProxyStatement(0);
        returned[0] = 8;
        assertEquals(1, prepared.getProxyStatement(0)[0]);

        PreparedStatement copy = prepared.copyStatement();
        returned = copy.getProxyStatement(0);
        returned[0] = 7;
        assertEquals(1, copy.getProxyStatement(0)[0]);
        assertEquals(1, prepared.getProxyStatement(0)[0]);
    }

    @Test
    public void testQueryRequestMetadataBeforeDriverComputation() {
        PreparedStatement prepared =
            preparedStatement("select count(*) from table", (byte)5);
        QueryRequest request =
            new QueryRequest().setPreparedStatement(prepared);

        new QueryDriver(request);

        assertEquals("ns", request.getNamespace());
        assertEquals("table", request.getTableName());
    }

    private static PreparedStatement preparedStatement(String sql,
                                                       byte operation) {
        ArrayList<byte[]> proxyStatements = new ArrayList<byte[]>();
        proxyStatements.add(new byte[] {1});
        ArrayList<String> namespaces = new ArrayList<String>();
        namespaces.add("ns");
        ArrayList<String> tableNames = new ArrayList<String>();
        tableNames.add("table");

        return new PreparedStatement(
            sql,
            null,
            null,
            proxyStatements,
            null,
            0,
            0,
            null,
            namespaces,
            tableNames,
            operation,
            0,
            null);
    }
}
