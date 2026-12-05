/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.operations;

import org.apache.flink.sql.parser.error.SqlValidateException;
import org.apache.flink.table.api.SqlParserException;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogConnection;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.SensitiveConnection;
import org.apache.flink.table.operations.DescribeConnectionOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.operations.ShowConnectionsOperation;
import org.apache.flink.table.operations.ShowCreateConnectionOperation;
import org.apache.flink.table.operations.ddl.AlterConnectionRenameOperation;
import org.apache.flink.table.operations.ddl.CreateConnectionOperation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for converting connection statements to operations. */
class SqlConnectionOperationConverterTest extends SqlNodeToOperationConversionTestBase {

    @Test
    void testCreateConnection() {
        Operation operation = parse("CREATE CONNECTION my_conn WITH ('k' = 'v')");
        assertThat(operation).isInstanceOf(CreateConnectionOperation.class);
        CreateConnectionOperation op = (CreateConnectionOperation) operation;

        assertThat(op.getConnectionIdentifier())
                .isEqualTo(ObjectIdentifier.of("builtin", "default", "my_conn"));
        assertThat(op.getSensitiveConnection().getOptions()).isEqualTo(Map.of("k", "v"));
        assertThat(op.getSensitiveConnection().getComment()).isNull();
        assertThat(op.isIgnoreIfExists()).isFalse();
        assertThat(op.isTemporary()).isFalse();
    }

    @Test
    void testCreateConnectionIfNotExists() {
        Operation operation = parse("CREATE CONNECTION IF NOT EXISTS my_conn WITH ('k' = 'v')");
        CreateConnectionOperation op = (CreateConnectionOperation) operation;
        assertThat(op.isIgnoreIfExists()).isTrue();
        assertThat(op.isTemporary()).isFalse();
    }

    @Test
    void testCreateTemporaryConnection() {
        Operation operation = parse("CREATE TEMPORARY CONNECTION my_conn WITH ('k' = 'v')");
        CreateConnectionOperation op = (CreateConnectionOperation) operation;
        assertThat(op.isTemporary()).isTrue();
        assertThat(op.isIgnoreIfExists()).isFalse();
    }

    @Test
    void testCreateTemporarySystemConnection() {
        Operation operation = parse("CREATE TEMPORARY SYSTEM CONNECTION my_conn WITH ('k' = 'v')");
        CreateConnectionOperation op = (CreateConnectionOperation) operation;
        assertThat(op.isTemporary()).isTrue();
    }

    @Test
    void testCreateConnectionWithComment() {
        Operation operation =
                parse("CREATE CONNECTION my_conn COMMENT 'hi there' WITH ('k' = 'v')");
        CreateConnectionOperation op = (CreateConnectionOperation) operation;
        SensitiveConnection conn = op.getSensitiveConnection();
        assertThat(conn.getComment()).isEqualTo("hi there");
    }

    @Test
    void testCreateConnectionWithFullyQualifiedName() {
        Operation operation = parse("CREATE CONNECTION cat1.db1.my_conn WITH ('k' = 'v')");
        CreateConnectionOperation op = (CreateConnectionOperation) operation;
        assertThat(op.getConnectionIdentifier())
                .isEqualTo(ObjectIdentifier.of("cat1", "db1", "my_conn"));
    }

    @Test
    void testCreateConnectionOptions() {
        Operation operation =
                parse("CREATE CONNECTION my_conn WITH ('k1' = 'v1', 'k2' = 'v2', 'k3' = 'v3')");
        CreateConnectionOperation op = (CreateConnectionOperation) operation;
        assertThat(op.getSensitiveConnection().getOptions())
                .isEqualTo(Map.of("k1", "v1", "k2", "v2", "k3", "v3"));
    }

    @Test
    void testAsSummaryStringMasksOptionValues() {
        Operation operation =
                parse(
                        "CREATE CONNECTION my_conn WITH ('user' = 'alice', 'password' = 'super-secret')");
        String summary = operation.asSummaryString();
        assertThat(summary).contains("user").contains("password").contains("****");
        assertThat(summary).doesNotContain("alice").doesNotContain("super-secret");
    }

    @Test
    void testCreateSystemConnectionWithoutTemporaryRejected() {
        assertThatThrownBy(() -> parse("CREATE SYSTEM CONNECTION my_conn WITH ('k' = 'v')"))
                .isInstanceOf(SqlParserException.class)
                .hasMessageContaining("CREATE SYSTEM CONNECTION is not supported");
    }

    @Test
    void testCreateConnectionWithEmptyOptionsRejected() {
        assertThatThrownBy(() -> parse("CREATE CONNECTION my_conn WITH ()"))
                .isInstanceOf(SqlValidateException.class)
                .hasMessageContaining("Connection property list can not be empty.");
    }

    @Test
    void testAlterConnectionRename() throws Exception {
        createPermanentConnection();
        Operation operation = parse("ALTER CONNECTION my_conn RENAME TO new_conn");
        assertThat(operation).isInstanceOf(AlterConnectionRenameOperation.class);
        AlterConnectionRenameOperation op = (AlterConnectionRenameOperation) operation;

        assertThat(op.getConnectionIdentifier())
                .isEqualTo(ObjectIdentifier.of("builtin", "default", "my_conn"));
        assertThat(op.getNewConnectionName()).isEqualTo("new_conn");
        assertThat(op.ignoreIfNotExists()).isFalse();
    }

    @Test
    void testAlterConnectionRenameIfExists() throws Exception {
        createPermanentConnection();
        Operation operation = parse("ALTER CONNECTION IF EXISTS my_conn RENAME TO new_conn");
        AlterConnectionRenameOperation op = (AlterConnectionRenameOperation) operation;
        assertThat(op.ignoreIfNotExists()).isTrue();
    }

    @Test
    void testAlterConnectionRenameWithFullyQualifiedName() throws Exception {
        createPermanentConnection();
        Operation operation =
                parse("ALTER CONNECTION builtin.`default`.my_conn RENAME TO new_conn");
        AlterConnectionRenameOperation op = (AlterConnectionRenameOperation) operation;
        assertThat(op.getConnectionIdentifier())
                .isEqualTo(ObjectIdentifier.of("builtin", "default", "my_conn"));
        assertThat(op.getNewConnectionName()).isEqualTo("new_conn");
    }

    @ParameterizedTest
    @ValueSource(strings = {"db.c2", "cat.db.c2"})
    void testAlterConnectionRenameRejectsQualifiedTarget(String target) throws Exception {
        createPermanentConnection();
        assertThatThrownBy(() -> parse("ALTER CONNECTION my_conn RENAME TO " + target))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "The new connection name must be a simple identifier, but was '%s'.",
                        target);
    }

    @Test
    void testAlterConnectionRenameRejectsMissingSource() {
        assertThatThrownBy(() -> parse("ALTER CONNECTION missing_conn RENAME TO new_conn"))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Connection with identifier 'builtin.default.missing_conn' does not exist.");
    }

    @Test
    void testShowCreateConnection() {
        createTemporaryConnection("my_conn");

        Operation operation = parse("SHOW CREATE CONNECTION my_conn");
        assertThat(operation).isInstanceOf(ShowCreateConnectionOperation.class);
        ShowCreateConnectionOperation op = (ShowCreateConnectionOperation) operation;

        assertThat(op.getConnectionIdentifier())
                .isEqualTo(ObjectIdentifier.of("builtin", "default", "my_conn"));
        assertThat(op.getConnection().getOptions()).containsEntry("k", "v");
        assertThat(op.getConnection().getOptions()).doesNotContainKey("password");
        assertThat(op.isTemporary()).isTrue();
    }

    @Test
    void testShowCreateConnectionWithFullyQualifiedName() {
        createTemporaryConnection("my_conn");

        Operation operation = parse("SHOW CREATE CONNECTION `builtin`.`default`.`my_conn`");
        ShowCreateConnectionOperation op = (ShowCreateConnectionOperation) operation;

        assertThat(op.getConnectionIdentifier())
                .isEqualTo(ObjectIdentifier.of("builtin", "default", "my_conn"));
    }

    @Test
    void testShowCreateConnectionMissingConnectionRejected() {
        assertThatThrownBy(() -> parse("SHOW CREATE CONNECTION missing_conn"))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "Could not execute SHOW CREATE CONNECTION. Connection with identifier");
    }

    @ParameterizedTest(name = "{index}: {0}")
    @MethodSource("inputForShowConnectionsTest")
    void testShowConnections(String sql, String expectedDatabaseName, String expectedSummary) {
        Operation operation = parse(sql);
        assertThat(operation).isInstanceOf(ShowConnectionsOperation.class);
        ShowConnectionsOperation showConnectionsOperation = (ShowConnectionsOperation) operation;
        assertThat(showConnectionsOperation.getDatabaseName()).isEqualTo(expectedDatabaseName);
        assertThat(operation.asSummaryString()).isEqualTo(expectedSummary);
    }

    private static Stream<Arguments> inputForShowConnectionsTest() {
        return Stream.of(
                Arguments.of("SHOW CONNECTIONS", "default", "SHOW CONNECTIONS"),
                Arguments.of(
                        "SHOW CONNECTIONS FROM db1", "db1", "SHOW CONNECTIONS FROM builtin.db1"),
                Arguments.of("SHOW CONNECTIONS IN cat1.db1", "db1", "SHOW CONNECTIONS IN cat1.db1"),
                Arguments.of(
                        "SHOW CONNECTIONS LIKE '%conn%'",
                        "default", "SHOW CONNECTIONS LIKE '%conn%'"),
                Arguments.of(
                        "SHOW CONNECTIONS NOT LIKE 'tmp_%'",
                        "default", "SHOW CONNECTIONS NOT LIKE 'tmp_%'"));
    }

    @ParameterizedTest
    @MethodSource("describeConnectionCases")
    void testDescribeConnection(
            String statement, ObjectIdentifier expectedIdentifier, boolean expectedExtended) {
        Operation operation = parse(statement);
        assertThat(operation).isInstanceOf(DescribeConnectionOperation.class);
        DescribeConnectionOperation op = (DescribeConnectionOperation) operation;

        assertThat(op.getConnectionIdentifier()).isEqualTo(expectedIdentifier);
        assertThat(op.isExtended()).isEqualTo(expectedExtended);
    }

    private static Stream<Arguments> describeConnectionCases() {
        return Stream.of(
                Arguments.of(
                        "DESCRIBE CONNECTION my_conn",
                        ObjectIdentifier.of("builtin", "default", "my_conn"),
                        false),
                Arguments.of(
                        "DESC CONNECTION EXTENDED my_conn",
                        ObjectIdentifier.of("builtin", "default", "my_conn"),
                        true),
                Arguments.of(
                        "DESCRIBE CONNECTION cat1.db1.my_conn",
                        ObjectIdentifier.of("cat1", "db1", "my_conn"),
                        false));
    }

    private void createPermanentConnection() throws Exception {
        catalog.createConnection(
                new ObjectPath(catalogManager.getCurrentDatabase(), "my_conn"),
                CatalogConnection.of(Map.of("k", "v"), null),
                false);
    }

    private void createTemporaryConnection(String connectionName) {
        catalogManager.createTemporaryConnection(
                SensitiveConnection.of(
                        Map.of("type", "default", "k", "v", "password", "super-secret"),
                        "hi there"),
                ObjectIdentifier.of(
                        catalogManager.getCurrentCatalog(),
                        catalogManager.getCurrentDatabase(),
                        connectionName),
                false);
    }
}
