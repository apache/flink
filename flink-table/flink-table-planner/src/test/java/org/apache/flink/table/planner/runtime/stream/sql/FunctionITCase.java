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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.annotation.HintFlag;
import org.apache.flink.table.annotation.InputGroup;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogDatabaseImpl;
import org.apache.flink.table.catalog.CatalogDescriptor;
import org.apache.flink.table.catalog.CatalogFunction;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.AggregateFunction;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.planner.factories.utils.TestCollectionTableFactory;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.table.resource.ResourceType;
import org.apache.flink.table.resource.ResourceUri;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.inference.TypeStrategies;
import org.apache.flink.table.types.logical.RawType;
import org.apache.flink.testutils.junit.utils.TempDirUtils;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;
import org.apache.flink.util.UserClassLoaderJarTestUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.invoke.MethodHandle;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.utils.UserDefinedFunctions.GENERATED_LOWER_UDF_CLASS;
import static org.apache.flink.table.utils.UserDefinedFunctions.GENERATED_LOWER_UDF_CODE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * Tests for catalog and system functions in a table environment.
 *
 * <p>Note: This class is meant for testing the core function support. Use {@code
 * org.apache.flink.table.planner.functions.BuiltInFunctionTestBase} for testing individual function
 * implementations.
 */
public class FunctionITCase extends StreamingTestBase {

    private static final String TEST_FUNCTION = TestUDF.class.getName();

    private static final Random random = new Random();
    private String udfClassName;
    private String jarPath;

    @BeforeEach
    @Override
    public void before() throws Exception {
        super.before();
        udfClassName = GENERATED_LOWER_UDF_CLASS + random.nextInt(50);
        jarPath =
                UserClassLoaderJarTestUtils.createJarFile(
                                TempDirUtils.newFolder(
                                        tempFolder(),
                                        String.format("test-jar-%s", UUID.randomUUID())),
                                "test-classloader-udf.jar",
                                udfClassName,
                                String.format(GENERATED_LOWER_UDF_CODE, udfClassName))
                        .toURI()
                        .toString();
    }

    @Test
    void testCreateCatalogFunctionInDefaultCatalog() {
        String ddl1 = "create function f1 as 'org.apache.flink.function.TestFunction'";
        tEnv().executeSql(ddl1);
        assertThat(List.of(tEnv().listFunctions())).contains("f1");

        tEnv().executeSql("DROP FUNCTION IF EXISTS default_catalog.default_database.f1");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f1");
    }

    @Test
    void testCreateFunctionWithFullPath() {
        String ddl1 =
                "create function default_catalog.default_database.f2 as"
                        + " 'org.apache.flink.function.TestFunction'";
        tEnv().executeSql(ddl1);
        assertThat(List.of(tEnv().listFunctions())).contains("f2");

        tEnv().executeSql("DROP FUNCTION IF EXISTS default_catalog.default_database.f2");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f2");
    }

    @Test
    void testCreateFunctionWithoutCatalogIdentifier() {
        String ddl1 =
                "create function default_database.f3 as"
                        + " 'org.apache.flink.function.TestFunction'";
        tEnv().executeSql(ddl1);
        assertThat(List.of(tEnv().listFunctions())).contains("f3");

        tEnv().executeSql("DROP FUNCTION IF EXISTS default_catalog.default_database.f3");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f3");
    }

    @Test
    void testDynamicDatetimeFunctions() {
        assertThatNoException()
                .isThrownBy(
                        () ->
                                tEnv().sqlQuery(
                                                "SELECT CURRENT_TIMESTAMP, CURRENT_TIMESTAMP(),"
                                                        + " LOCALTIME, LOCALTIME(),"
                                                        + " CURRENT_TIME, CURRENT_TIME(),"
                                                        + " LOCALTIMESTAMP, LOCALTIMESTAMP(),"
                                                        + " CURRENT_DATE, CURRENT_DATE()")
                                        .execute());
    }

    @Test
    void testDynamicDatetimeFunctionsAreEqual() {
        TableResult tableResult =
                tEnv().sqlQuery(
                                "SELECT CURRENT_TIMESTAMP = CURRENT_TIMESTAMP(),"
                                        + " LOCALTIME = LOCALTIME(),"
                                        + " CURRENT_TIME = CURRENT_TIME(),"
                                        + " LOCALTIMESTAMP = LOCALTIMESTAMP(),"
                                        + " CURRENT_DATE = CURRENT_DATE()")
                        .execute();
        List<Row> actualRows = CollectionUtil.iteratorToList(tableResult.collect());
        assertThat(actualRows).isEqualTo(List.of(Row.of(true, true, true, true, true)));
    }

    @Test
    void testCreateFunctionCatalogNotExists() {
        String ddl1 =
                "create function catalog1.database1.f3 as 'org.apache.flink.function.TestFunction'";

        try {
            tEnv().executeSql(ddl1);
        } catch (Exception e) {
            assertThat(e).hasMessage("Catalog catalog1 does not exist");
        }
    }

    @Test
    void testCreateFunctionDBNotExists() {
        String ddl1 =
                "create function default_catalog.database1.f3 as 'org.apache.flink.function.TestFunction'";

        assertThatThrownBy(() -> tEnv().executeSql(ddl1))
                .hasMessage(
                        "Could not execute CREATE CATALOG FUNCTION:"
                                + " (catalogFunction: [Optional[This is a user-defined function]], identifier:"
                                + " [`default_catalog`.`database1`.`f3`], ignoreIfExists: [false], isTemporary: [false])");
    }

    @Test
    void testCreateTemporaryCatalogFunction() {
        String ddl1 =
                "create temporary function default_catalog.default_database.f4"
                        + " as '"
                        + TEST_FUNCTION
                        + "'";

        String ddl2 =
                "create temporary function if not exists default_catalog.default_database.f4"
                        + " as '"
                        + TEST_FUNCTION
                        + "'";

        String ddl3 = "drop temporary function default_catalog.default_database.f4";

        String ddl4 = "drop temporary function if exists default_catalog.default_database.f4";

        tEnv().executeSql(ddl1);
        assertThat(List.of(tEnv().listFunctions())).contains("f4");

        tEnv().executeSql(ddl2);
        assertThat(List.of(tEnv().listFunctions())).contains("f4");

        tEnv().executeSql(ddl3);
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f4");

        tEnv().executeSql(ddl1);
        assertThatThrownBy(() -> tEnv().executeSql(ddl1))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Could not register temporary catalog function. A function 'default_catalog.default_database.f4' does already exist.");

        tEnv().executeSql(ddl3);
        tEnv().executeSql(ddl4);
        assertThatThrownBy(() -> tEnv().executeSql(ddl3))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "Temporary catalog function `default_catalog`.`default_database`.`f4`"
                                + " doesn't exist");
    }

    @Test
    void testCreateTemporarySystemFunction() {
        String ddl1 = "create temporary system function f5" + " as '" + TEST_FUNCTION + "'";

        String ddl2 =
                "create temporary system function if not exists f5" + " as '" + TEST_FUNCTION + "'";

        String ddl3 = "drop temporary system function f5";

        tEnv().executeSql(ddl1);
        tEnv().executeSql(ddl2);
        tEnv().executeSql(ddl3);
    }

    @Test
    void testCreateTemporarySystemFunctionByUsingJar() throws Exception {
        String ddl =
                String.format(
                        "CREATE TEMPORARY SYSTEM FUNCTION f10 AS '%s' USING JAR '%s'",
                        udfClassName, jarPath);
        tEnv().executeSql(ddl);
        assertThat(List.of(tEnv().listFunctions())).contains("f10");

        try (CloseableIterator<Row> itor = tEnv().executeSql("SHOW JARS").collect()) {
            assertThat(itor.hasNext()).isFalse();
        }

        tEnv().executeSql("DROP TEMPORARY SYSTEM FUNCTION f10");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f10");
    }

    @Test
    void testCreateTemporarySystemFunctionWithTableAPI() {
        ResourceUri resourceUri = new ResourceUri(ResourceType.JAR, jarPath);
        tEnv().createTemporarySystemFunction("f10", udfClassName, List.of(resourceUri));
        assertThat(List.of(tEnv().listFunctions())).contains("f10");

        tEnv().executeSql("DROP TEMPORARY SYSTEM FUNCTION f10");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f10");
    }

    @Test
    void testUserDefinedTemporarySystemFunctionWithTableAPI() throws Exception {
        ResourceUri resourceUri = new ResourceUri(ResourceType.JAR, jarPath);
        String dropFunctionSql = "DROP TEMPORARY SYSTEM FUNCTION lowerUdf";
        testUserDefinedFunctionByUsingJar(
                environment ->
                        environment.createTemporarySystemFunction(
                                "lowerUdf", udfClassName, List.of(resourceUri)),
                dropFunctionSql);
    }

    @Test
    void testCreateCatalogFunctionByUsingJar() {
        String ddl =
                String.format(
                        "CREATE FUNCTION default_database.f11 AS '%s' USING JAR '%s'",
                        udfClassName, jarPath);
        tEnv().executeSql(ddl);
        assertThat(List.of(tEnv().listFunctions())).contains("f11");

        tEnv().executeSql("DROP FUNCTION default_database.f11");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f11");
    }

    @Test
    void testCreateCatalogFunctionWithTableAPI() {
        ResourceUri resourceUri = new ResourceUri(ResourceType.JAR, jarPath);
        tEnv().createFunction("f11", udfClassName, List.of(resourceUri));
        assertThat(List.of(tEnv().listFunctions())).contains("f11");

        tEnv().executeSql("DROP FUNCTION default_database.f11");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f11");
    }

    @Test
    void testUserDefinedCatalogFunctionWithTableAPI() throws Exception {
        ResourceUri resourceUri = new ResourceUri(ResourceType.JAR, jarPath);
        String dropFunctionSql = "DROP FUNCTION default_database.lowerUdf";
        testUserDefinedFunctionByUsingJar(
                environment ->
                        environment.createFunction("lowerUdf", udfClassName, List.of(resourceUri)),
                dropFunctionSql);
    }

    @Test
    void testCreateTemporaryCatalogFunctionByUsingJar() {
        String ddl =
                String.format(
                        "CREATE TEMPORARY FUNCTION default_database.f12 AS '%s' USING JAR '%s'",
                        udfClassName, jarPath);
        tEnv().executeSql(ddl);
        assertThat(List.of(tEnv().listFunctions())).contains("f12");

        tEnv().executeSql("DROP TEMPORARY FUNCTION default_database.f12");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f12");
    }

    @Test
    void testCreateTemporaryCatalogFunctionWithTableAPI() {
        ResourceUri resourceUri = new ResourceUri(ResourceType.JAR, jarPath);
        tEnv().createTemporaryFunction("f12", udfClassName, List.of(resourceUri));
        assertThat(List.of(tEnv().listFunctions())).contains("f12");

        tEnv().executeSql("DROP TEMPORARY FUNCTION default_database.f12");
        assertThat(List.of(tEnv().listFunctions())).doesNotContain("f12");
    }

    @Test
    void testUserDefinedTemporaryCatalogFunctionWithTableAPI() throws Exception {
        ResourceUri resourceUri = new ResourceUri(ResourceType.JAR, jarPath);
        String dropFunctionSql = "DROP TEMPORARY FUNCTION default_database.lowerUdf";
        testUserDefinedFunctionByUsingJar(
                environment ->
                        environment.createTemporaryFunction(
                                "lowerUdf", udfClassName, List.of(resourceUri)),
                dropFunctionSql);
    }

    @Test
    void testAlterFunction() throws Exception {
        String create = "create function f3 as 'org.apache.flink.function.TestFunction'";
        String alter = "alter function f3 as 'org.apache.flink.function.TestFunction2'";

        ObjectPath objectPath = new ObjectPath("default_database", "f3");
        assertThat(tEnv().getCatalog("default_catalog")).isPresent();
        Catalog catalog = tEnv().getCatalog("default_catalog").get();
        tEnv().executeSql(create);
        CatalogFunction beforeUpdate = catalog.getFunction(objectPath);
        assertThat(beforeUpdate.getClassName()).isEqualTo("org.apache.flink.function.TestFunction");

        tEnv().executeSql(alter);
        CatalogFunction afterUpdate = catalog.getFunction(objectPath);
        assertThat(afterUpdate.getClassName()).isEqualTo("org.apache.flink.function.TestFunction2");
    }

    @Test
    void testAlterFunctionNonExists() {
        String alterUndefinedFunction =
                "ALTER FUNCTION default_catalog.default_database.f4"
                        + " as 'org.apache.flink.function.TestFunction'";

        String alterFunctionInWrongCatalog =
                "ALTER FUNCTION catalog1.default_database.f4 "
                        + "as 'org.apache.flink.function.TestFunction'";

        String alterFunctionInWrongDB =
                "ALTER FUNCTION default_catalog.db1.f4 "
                        + "as 'org.apache.flink.function.TestFunction'";

        assertThatThrownBy(() -> tEnv().executeSql(alterUndefinedFunction))
                .hasMessage(
                        "Function default_database.f4 does not exist in Catalog default_catalog.");

        assertThatThrownBy(() -> tEnv().executeSql(alterFunctionInWrongCatalog))
                .hasMessage("Catalog catalog1 does not exist");

        assertThatThrownBy(() -> tEnv().executeSql(alterFunctionInWrongDB))
                .hasMessage("Function db1.f4 does not exist in Catalog default_catalog.");
    }

    @Test
    void testAlterTemporaryCatalogFunction() {
        String alterTemporary =
                "ALTER TEMPORARY FUNCTION default_catalog.default_database.f4"
                        + " as 'org.apache.flink.function.TestFunction'";

        assertThatThrownBy(() -> tEnv().executeSql(alterTemporary))
                .hasMessage("Alter temporary catalog function is not supported");
    }

    @Test
    void testAlterTemporarySystemFunction() {
        String alterTemporary =
                "ALTER TEMPORARY SYSTEM FUNCTION default_catalog.default_database.f4"
                        + " as 'org.apache.flink.function.TestFunction'";

        assertThatThrownBy(() -> tEnv().executeSql(alterTemporary))
                .hasMessage("Alter temporary system function is not supported");
    }

    @Test
    void testDropFunctionNonExists() {
        String dropUndefinedFunction = "DROP FUNCTION default_catalog.default_database.f4";

        String dropFunctionInWrongCatalog = "DROP FUNCTION catalog1.default_database.f4";

        String dropFunctionInWrongDB = "DROP FUNCTION default_catalog.db1.f4";

        assertThatThrownBy(() -> tEnv().executeSql(dropUndefinedFunction))
                .hasMessage(
                        "Function default_database.f4 does not exist in Catalog default_catalog.");

        assertThatThrownBy(() -> tEnv().executeSql(dropFunctionInWrongCatalog))
                .hasMessage("Catalog catalog1 does not exist");

        assertThatThrownBy(() -> tEnv().executeSql(dropFunctionInWrongDB))
                .hasMessage("Function db1.f4 does not exist in Catalog default_catalog.");
    }

    @Test
    void testDropTemporaryFunctionNonExits() {
        String dropUndefinedFunction =
                "DROP TEMPORARY FUNCTION default_catalog.default_database.f4";
        String dropFunctionInWrongCatalog = "DROP TEMPORARY FUNCTION catalog1.default_database.f4";
        String dropFunctionInWrongDB = "DROP TEMPORARY FUNCTION default_catalog.db1.f4";

        assertThatThrownBy(() -> tEnv().executeSql(dropUndefinedFunction))
                .hasMessage(
                        "Temporary catalog function `default_catalog`.`default_database`.`f4` doesn't exist");

        assertThatThrownBy(() -> tEnv().executeSql(dropFunctionInWrongCatalog))
                .hasMessage(
                        "Temporary catalog function `catalog1`.`default_database`.`f4` doesn't exist");

        assertThatThrownBy(() -> tEnv().executeSql(dropFunctionInWrongDB))
                .hasMessage(
                        "Temporary catalog function "
                                + "`default_catalog`.`db1`.`f4` doesn't exist");
    }

    @Test
    void testCreateDropTemporaryCatalogFunctionsWithDifferentIdentifier() {
        String createNoCatalogDB = "create temporary function f4" + " as '" + TEST_FUNCTION + "'";

        String dropNoCatalogDB = "drop temporary function f4";

        tEnv().executeSql(createNoCatalogDB);
        tEnv().executeSql(dropNoCatalogDB);

        String createNonExistsCatalog =
                "create temporary function catalog1.default_database.f4"
                        + " as '"
                        + TEST_FUNCTION
                        + "'";

        String dropNonExistsCatalog = "drop temporary function catalog1.default_database.f4";

        tEnv().executeSql(createNonExistsCatalog);
        tEnv().executeSql(dropNonExistsCatalog);

        String createNonExistsDB =
                "create temporary function default_catalog.db1.f4" + " as '" + TEST_FUNCTION + "'";

        String dropNonExistsDB = "drop temporary function default_catalog.db1.f4";

        tEnv().executeSql(createNonExistsDB);
        tEnv().executeSql(dropNonExistsDB);
    }

    @Test
    void testDropTemporarySystemFunction() {
        String ddl1 = "create temporary system function f5 as '" + TEST_FUNCTION + "'";

        String ddl2 = "drop temporary system function f5";

        String ddl3 = "drop temporary system function if exists f5";

        tEnv().executeSql(ddl1);
        tEnv().executeSql(ddl2);
        tEnv().executeSql(ddl3);

        assertThatThrownBy(() -> tEnv().executeSql(ddl2))
                .hasMessage(
                        "Could not drop temporary system function. A function named 'f5' doesn't exist.");
    }

    @Test
    void testUserDefinedRegularCatalogFunction() throws Exception {
        String functionDDL = "create function addOne as '" + TEST_FUNCTION + "'";

        String dropFunctionDDL = "drop function addOne";
        testUserDefinedCatalogFunction(functionDDL);
        // delete the function
        tEnv().executeSql(dropFunctionDDL);
    }

    @Test
    void testUserDefinedTemporaryCatalogFunction() throws Exception {
        String functionDDL = "create temporary function addOne as '" + TEST_FUNCTION + "'";

        String dropFunctionDDL = "drop temporary function addOne";
        testUserDefinedCatalogFunction(functionDDL);
        // delete the function
        tEnv().executeSql(dropFunctionDDL);
    }

    @Test
    void testUserDefinedTemporarySystemFunctionByUsingJar() throws Exception {
        String functionDDL =
                String.format(
                        "create temporary system function lowerUdf as '%s' using jar '%s'",
                        udfClassName, jarPath);

        String dropFunctionDDL = "drop temporary system function lowerUdf";
        testUserDefinedFunctionByUsingJar(env -> env.executeSql(functionDDL), dropFunctionDDL);
    }

    @Test
    void testUserDefinedRegularCatalogFunctionByUsingJar() throws Exception {
        String functionDDL =
                String.format(
                        "create function lowerUdf as '%s' using jar '%s'", udfClassName, jarPath);

        String dropFunctionDDL = "drop function lowerUdf";
        testUserDefinedFunctionByUsingJar(env -> env.executeSql(functionDDL), dropFunctionDDL);
    }

    @Test
    void testUserDefinedTemporaryCatalogFunctionByUsingJar() throws Exception {
        String functionDDL =
                String.format(
                        "create temporary function lowerUdf as '%s' using jar '%s'",
                        udfClassName, jarPath);

        String dropFunctionDDL = "drop temporary function lowerUdf";
        testUserDefinedFunctionByUsingJar(env -> env.executeSql(functionDDL), dropFunctionDDL);
    }

    @Test
    void testUserDefinedTemporarySystemFunction() throws Exception {
        String functionDDL = "create temporary system function addOne as '" + TEST_FUNCTION + "'";

        String dropFunctionDDL = "drop temporary system function addOne";
        testUserDefinedCatalogFunction(functionDDL);
        // delete the function
        tEnv().executeSql(dropFunctionDDL);
    }

    @Test
    void testExpressionReducerByUsingJar() {
        String functionDDL =
                String.format(
                        "create temporary function lowerUdf as '%s' using jar '%s'",
                        udfClassName, jarPath);
        tEnv().executeSql(functionDDL);

        TableResult tableResult = tEnv().executeSql("SELECT lowerUdf('HELLO')");

        List<Row> actualRows = CollectionUtil.iteratorToList(tableResult.collect());
        assertThat(actualRows).isEqualTo(List.of(Row.of("hello")));

        tEnv().executeSql("drop temporary function lowerUdf");
    }

    /** Test udf class. */
    public static class TestUDF extends ScalarFunction {

        public Integer eval(Integer a, Integer b) {
            return a + b;
        }
    }

    private void testUserDefinedCatalogFunction(String createFunctionDDL) throws Exception {
        List<Row> sourceData =
                List.of(
                        Row.of(1, "1000", 2),
                        Row.of(2, "1", 3),
                        Row.of(3, "2000", 4),
                        Row.of(1, "2", 2),
                        Row.of(2, "3000", 3));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        String sourceDDL =
                "create table t1(a int, b varchar, c int) with ('connector' = 'COLLECTION')";
        String sinkDDL =
                "create table t2(a int, b varchar, c int) with ('connector' = 'COLLECTION')";

        String query = "select t1.a, t1.b, addOne(t1.a, 1) as c from t1";

        tEnv().executeSql(sourceDDL);
        tEnv().executeSql(sinkDDL);
        tEnv().executeSql(createFunctionDDL);
        Table t2 = tEnv().sqlQuery(query);
        t2.executeInsert("t2").await();

        List<Row> result = TestCollectionTableFactory.RESULT();
        assertThat(result).isEqualTo(sourceData);

        tEnv().executeSql("drop table t1");
        tEnv().executeSql("drop table t2");
    }

    private void testUserDefinedFunctionByUsingJar(FunctionCreator creator, String dropFunctionDDL)
            throws Exception {
        List<Row> sourceData =
                List.of(
                        Row.of(1, "JARK"),
                        Row.of(2, "RON"),
                        Row.of(3, "LeoNard"),
                        Row.of(1, "FLINK"),
                        Row.of(2, "CDC"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        String sourceDDL = "create table t1(a int, b varchar) with ('connector' = 'COLLECTION')";
        String sinkDDL = "create table t2(a int, b varchar) with ('connector' = 'COLLECTION')";

        String query = "select a, lowerUdf(b) from t1";

        tEnv().executeSql(sourceDDL);
        tEnv().executeSql(sinkDDL);
        creator.createFunction(tEnv());
        Table t2 = tEnv().sqlQuery(query);
        t2.executeInsert("t2").await();

        List<Row> result = TestCollectionTableFactory.RESULT();
        List<Row> expected =
                List.of(
                        Row.of(1, "jark"),
                        Row.of(2, "ron"),
                        Row.of(3, "leonard"),
                        Row.of(1, "flink"),
                        Row.of(2, "cdc"));
        assertThat(result).isEqualTo(expected);

        tEnv().executeSql("drop table t1");
        tEnv().executeSql("drop table t2");
        // delete the function
        tEnv().executeSql(dropFunctionDDL);
    }

    @Test
    void testPrimitiveScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of(1, 1L, "-"), Row.of(2, 2L, "--"), Row.of(3, 3L, "---"));

        final List<Row> sinkData =
                List.of(Row.of(1, 3L, "-"), Row.of(2, 6L, "--"), Row.of(3, 9L, "---"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE TestTable(i INT NOT NULL, b BIGINT NOT NULL, s STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "PrimitiveScalarFunction", PrimitiveScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO TestTable SELECT i, PrimitiveScalarFunction(i, b, s), s FROM TestTable")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testNullScalarFunction() throws Exception {
        final List<Row> sinkData =
                Collections.singletonList(
                        Row.of("Boolean", "String", "<<unknown>>", "String", "Object", "Boolean"));

        TestCollectionTableFactory.reset();

        tEnv().executeSql(
                        "CREATE TABLE TestTable(s1 STRING, s2 STRING, s3 STRING, s4 STRING, s5 STRING, s6 STRING) "
                                + "WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "ClassNameScalarFunction", ClassNameScalarFunction.class);
        tEnv().createTemporarySystemFunction(
                        "ClassNameOrUnknownScalarFunction", ClassNameOrUnknownScalarFunction.class);
        tEnv().createTemporarySystemFunction(
                        "WildcardClassNameScalarFunction", WildcardClassNameScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO TestTable SELECT "
                                + "ClassNameScalarFunction(NULL), "
                                + "ClassNameScalarFunction(CAST(NULL AS STRING)), "
                                + "ClassNameOrUnknownScalarFunction(NULL), "
                                + "ClassNameOrUnknownScalarFunction(CAST(NULL AS STRING)), "
                                + "WildcardClassNameScalarFunction(NULL), "
                                + "WildcardClassNameScalarFunction(CAST(NULL AS BOOLEAN))")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testRowScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(
                        Row.of(1, Row.of(1, "1")),
                        Row.of(2, Row.of(2, "2")),
                        Row.of(3, Row.of(3, "3")));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE TestTable(i INT, r ROW<i INT, s STRING>) "
                                + "WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction("RowScalarFunction", RowScalarFunction.class);
        // the names of the function input and r differ
        tEnv().executeSql("INSERT INTO TestTable SELECT i, RowScalarFunction(r) FROM TestTable")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sourceData);
    }

    @Test
    void testComplexScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(
                        Row.of(1, new byte[] {1, 2, 3}),
                        Row.of(2, new byte[] {2, 3, 4}),
                        Row.of(3, new byte[] {3, 4, 5}),
                        Row.of(null, null));

        final List<Row> sinkData =
                List.of(
                        Row.of(
                                1,
                                "1+2012-12-12 12:12:12.123456789",
                                "[1, 2, 3]+2012-12-12 12:12:12.123456789",
                                new BigDecimal("123.40"),
                                ByteBuffer.wrap(new byte[] {1, 2, 3})),
                        Row.of(
                                2,
                                "2+2012-12-12 12:12:12.123456789",
                                "[2, 3, 4]+2012-12-12 12:12:12.123456789",
                                new BigDecimal("123.40"),
                                ByteBuffer.wrap(new byte[] {2, 3, 4})),
                        Row.of(
                                3,
                                "3+2012-12-12 12:12:12.123456789",
                                "[3, 4, 5]+2012-12-12 12:12:12.123456789",
                                new BigDecimal("123.40"),
                                ByteBuffer.wrap(new byte[] {3, 4, 5})),
                        Row.of(
                                null,
                                "null+2012-12-12 12:12:12.123456789",
                                "null+2012-12-12 12:12:12.123456789",
                                new BigDecimal("123.40"),
                                null));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        final RawType<Object> rawType =
                new RawType<>(
                        Object.class,
                        new KryoSerializer<>(Object.class, new SerializerConfigImpl()));

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(i INT, b BYTES) "
                                + "WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable("
                                + "  i INT, "
                                + "  s1 STRING, "
                                + "  s2 STRING, "
                                + "  d DECIMAL(5, 2),"
                                + "  r "
                                + rawType.asSerializableString()
                                + ") "
                                + "WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction("ComplexScalarFunction", ComplexScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT "
                                + "  i, "
                                + "  ComplexScalarFunction(i, TIMESTAMP '2012-12-12 12:12:12.123456789'), "
                                + "  ComplexScalarFunction(b, TIMESTAMP '2012-12-12 12:12:12.123456789'),"
                                + "  ComplexScalarFunction(), "
                                + "  ComplexScalarFunction(b) "
                                + "FROM SourceTable")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testCustomScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of(1), Row.of(2), Row.of(3), Row.of((Integer) null));

        final List<Row> sinkData =
                List.of(Row.of(1, 1, 5), Row.of(2, 2, 5), Row.of(3, 3, 5), Row.of(null, null, 5));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql("CREATE TABLE SourceTable(i INT) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(i1 INT, i2 INT, i3 INT) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction("CustomScalarFunction", CustomScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT "
                                + "  i, "
                                + "  CustomScalarFunction(i), "
                                + "  CustomScalarFunction(CAST(NULL AS INT), 5, i, i) "
                                + "FROM SourceTable")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testVarArgScalarFunction() {
        final List<Row> sourceData = List.of(Row.of("Bob", 1), Row.of("Alice", 2));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable("
                                + "  s STRING, "
                                + "  i INT"
                                + ")"
                                + "WITH ("
                                + "  'connector' = 'COLLECTION'"
                                + ")");

        tEnv().createTemporarySystemFunction("VarArgScalarFunction", VarArgScalarFunction.class);

        final TableResult result =
                tEnv().executeSql(
                                "SELECT "
                                        + "  VarArgScalarFunction(), "
                                        + "  VarArgScalarFunction(i), "
                                        + "  VarArgScalarFunction(i, i), "
                                        + "  VarArgScalarFunction(s), "
                                        + "  VarArgScalarFunction(s, i) "
                                        + "FROM SourceTable");

        final List<Row> actual = CollectionUtil.iteratorToList(result.collect());
        final List<Row> expected =
                List.of(
                        Row.of(
                                "(INT...)",
                                "(INT...)",
                                "(INT...)",
                                "(STRING, INT...)",
                                "(STRING, INT...)"),
                        Row.of(
                                "(INT...)",
                                "(INT...)",
                                "(INT...)",
                                "(STRING, INT...)",
                                "(STRING, INT...)"));
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void testRawLiteralScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(
                        Row.of(1, DayOfWeek.MONDAY),
                        Row.of(2, DayOfWeek.FRIDAY),
                        Row.of(null, null));

        final Row[] sinkData =
                new Row[] {
                    Row.of(1, "MONDAY", DayOfWeek.MONDAY),
                    Row.of(1, "MONDAY", DayOfWeek.MONDAY),
                    Row.of(2, "FRIDAY", DayOfWeek.FRIDAY),
                    Row.of(2, "FRIDAY", DayOfWeek.FRIDAY),
                    Row.of(null, null, null),
                    Row.of(null, null, null)
                };

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        final RawType<DayOfWeek> rawType =
                new RawType<>(
                        DayOfWeek.class,
                        new KryoSerializer<>(DayOfWeek.class, new SerializerConfigImpl()));

        tEnv().executeSql(
                        "CREATE TABLE SourceTable("
                                + "  i INT, "
                                + "  r "
                                + rawType.asSerializableString()
                                + ") "
                                + "WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable("
                                + "  i INT, "
                                + "  s STRING, "
                                + "  r "
                                + rawType.asSerializableString()
                                + ") "
                                + "WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "RawLiteralScalarFunction", RawLiteralScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "  (SELECT "
                                + "    i, "
                                + "    RawLiteralScalarFunction(r, TRUE), "
                                + "    RawLiteralScalarFunction(r, FALSE) "
                                + "   FROM SourceTable)"
                                + "UNION ALL "
                                + "  (SELECT "
                                + "    i, "
                                + "    RawLiteralScalarFunction(r, TRUE), "
                                + "    RawLiteralScalarFunction(r, FALSE) "
                                + "  FROM SourceTable)")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).containsExactlyInAnyOrder(sinkData);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("inputForTestCalcLocalRefReuse")
    void testCalcLocalRefReuse(
            String sql, List<Row> expectedRows, int expectedDetCalls, int expectedNonDetCalls) {
        final List<Row> sourceData = List.of(Row.of("Bob"), Row.of("Alice"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);
        CountingUpperScalarFunction.COUNT.set(0);
        NonDeterministicCountingScalarFunction.COUNT.set(0);

        tEnv().createTemporarySystemFunction("Det", CountingUpperScalarFunction.class);
        tEnv().createTemporarySystemFunction(
                        "Nondet", NonDeterministicCountingScalarFunction.class);
        tEnv().executeSql("CREATE TABLE SourceTable (s STRING) WITH ('connector' = 'COLLECTION')");

        final List<Row> actual = CollectionUtil.iteratorToList(tEnv().executeSql(sql).collect());

        assertThat(actual).containsExactlyElementsOf(expectedRows);
        assertThat(CountingUpperScalarFunction.COUNT.get())
                .as("Deterministic invocations")
                .isEqualTo(expectedDetCalls);
        assertThat(NonDeterministicCountingScalarFunction.COUNT.get())
                .as("Non-deterministic invocations")
                .isEqualTo(expectedNonDetCalls);
    }

    static Stream<Arguments> inputForTestCalcLocalRefReuse() {
        return Stream.of(
                Arguments.of(
                        "SELECT Det(s), Det(s), Det(s) FROM SourceTable",
                        List.of(Row.of("BOB", "BOB", "BOB"), Row.of("ALICE", "ALICE", "ALICE")),
                        2, // expected localref calls: rows × 1 (cached)
                        0),
                Arguments.of(
                        "SELECT Det(s), Det(s), UPPER(s) FROM SourceTable",
                        List.of(Row.of("BOB", "BOB", "BOB"), Row.of("ALICE", "ALICE", "ALICE")),
                        2, // rows × 1 (cached); built-in UPPER not counted
                        0),
                Arguments.of(
                        "SELECT Det(Det(s)), Det(Det(s)), Det(Det(s)) FROM SourceTable",
                        List.of(Row.of("BOB", "BOB", "BOB"), Row.of("ALICE", "ALICE", "ALICE")),
                        4, // rows × 2 layers
                        0),
                Arguments.of(
                        "SELECT Nondet(s), Nondet(s), Nondet(s) FROM SourceTable",
                        List.of(
                                Row.of("BOB_1", "BOB_2", "BOB_3"),
                                Row.of("ALICE_4", "ALICE_5", "ALICE_6")),
                        0,
                        6 // rows × 3 projections
                        ),
                Arguments.of(
                        "SELECT Nondet(Det(s)), Nondet(Det(s)), Nondet(Det(s)) FROM SourceTable",
                        List.of(
                                Row.of("BOB_1", "BOB_2", "BOB_3"),
                                Row.of("ALICE_4", "ALICE_5", "ALICE_6")),
                        2, // rows × 1 (inner cached)
                        6 // rows × 3 projections
                        ),
                Arguments.of(
                        "SELECT Det(Nondet(s)), Det(Nondet(s)), Det(Nondet(s)) FROM SourceTable",
                        List.of(
                                Row.of("BOB_1", "BOB_2", "BOB_3"),
                                Row.of("ALICE_4", "ALICE_5", "ALICE_6")),
                        6, // rows × 3 (nondet input disables cache)
                        6 // rows × 3 projections
                        ),
                // shared Det in filter → cached once per row
                Arguments.of(
                        "SELECT s FROM SourceTable"
                                + " WHERE Det(s) IS NOT NULL AND Det(s) <> '' AND Det(s) <> ' '",
                        List.of(Row.of("Bob"), Row.of("Alice")),
                        2,
                        0),
                // mixed UDF + built-in
                Arguments.of(
                        "SELECT s FROM SourceTable"
                                + " WHERE Det(s) IS NOT NULL AND Det(s) <> '' AND UPPER(s) <> ''",
                        List.of(Row.of("Bob"), Row.of("Alice")),
                        2,
                        0),
                // nested Det in filter; both layers cached
                Arguments.of(
                        "SELECT s FROM SourceTable"
                                + " WHERE Det(Det(s)) IS NOT NULL"
                                + " AND Det(Det(s)) <> '' AND Det(Det(s)) <> ' '",
                        List.of(Row.of("Bob"), Row.of("Alice")),
                        4,
                        0),
                // non-deterministic in filter — never cached
                Arguments.of(
                        "SELECT s FROM SourceTable"
                                + " WHERE Nondet(s) IS NOT NULL"
                                + " AND Nondet(s) <> '' AND Nondet(s) <> ' '",
                        List.of(Row.of("Bob"), Row.of("Alice")),
                        0,
                        6),
                // outer nondet, inner Det cached
                Arguments.of(
                        "SELECT s FROM SourceTable"
                                + " WHERE Nondet(Det(s)) IS NOT NULL"
                                + " AND Nondet(Det(s)) <> '' AND Nondet(Det(s)) <> ' '",
                        List.of(Row.of("Bob"), Row.of("Alice")),
                        2,
                        6),
                // Det with nondet input → cache bypassed
                Arguments.of(
                        "SELECT s FROM SourceTable"
                                + " WHERE Det(Nondet(s)) IS NOT NULL"
                                + " AND Det(Nondet(s)) <> '' AND Det(Nondet(s)) <> ' '",
                        List.of(Row.of("Bob"), Row.of("Alice")),
                        6,
                        6),
                // filter ↔ projection share via unified program
                Arguments.of(
                        "SELECT Det(s) FROM SourceTable WHERE Det(s) = 'BOB'",
                        List.of(Row.of("BOB")),
                        2,
                        0),
                Arguments.of(
                        "SELECT Det(s), Det(s) FROM SourceTable WHERE Det(s) = 'BOB'",
                        List.of(Row.of("BOB", "BOB")),
                        2,
                        0),

                // ---------------------------------------------------------------------------
                // JSON construction scenarios. These verify that the localref / RexProgram CSE
                // cache also fires when the shared sub-expression is wrapped inside (or itself
                // is) a JSON_OBJECT / JSON_ARRAY / JSON_STRING call.
                // ---------------------------------------------------------------------------

                // JSON_OBJECT × 2 sharing inner Det → cached once per row.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE Det(s)),"
                                + " JSON_OBJECT(KEY 'b' VALUE Det(s))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":\"BOB\"}", "{\"b\":\"BOB\"}"),
                                Row.of("{\"a\":\"ALICE\"}", "{\"b\":\"ALICE\"}")),
                        2, // rows × 1 (cached)
                        0),
                // JSON_ARRAY × 2 sharing inner Det → cached.
                Arguments.of(
                        "SELECT JSON_ARRAY(Det(s)), JSON_ARRAY(Det(s)) FROM SourceTable",
                        List.of(
                                Row.of("[\"BOB\"]", "[\"BOB\"]"),
                                Row.of("[\"ALICE\"]", "[\"ALICE\"]")),
                        2,
                        0),
                // JSON_STRING × 2 sharing inner Det → cached.
                Arguments.of(
                        "SELECT JSON_STRING(Det(s)), JSON_STRING(Det(s)) FROM SourceTable",
                        List.of(Row.of("\"BOB\"", "\"BOB\""), Row.of("\"ALICE\"", "\"ALICE\"")),
                        2,
                        0),
                // Mixed JSON_OBJECT + JSON_ARRAY sharing same Det.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'k' VALUE Det(s)), JSON_ARRAY(Det(s))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"k\":\"BOB\"}", "[\"BOB\"]"),
                                Row.of("{\"k\":\"ALICE\"}", "[\"ALICE\"]")),
                        2,
                        0),
                // Mixed JSON_OBJECT + JSON_STRING sharing same Det.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'k' VALUE Det(s)), JSON_STRING(Det(s))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"k\":\"BOB\"}", "\"BOB\""),
                                Row.of("{\"k\":\"ALICE\"}", "\"ALICE\"")),
                        2,
                        0),
                // JSON_OBJECT × 3 sharing same Det → cached across all 3 sites.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE Det(s)),"
                                + " JSON_OBJECT(KEY 'b' VALUE Det(s)),"
                                + " JSON_OBJECT(KEY 'c' VALUE Det(s))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":\"BOB\"}", "{\"b\":\"BOB\"}", "{\"c\":\"BOB\"}"),
                                Row.of(
                                        "{\"a\":\"ALICE\"}",
                                        "{\"b\":\"ALICE\"}",
                                        "{\"c\":\"ALICE\"}")),
                        2,
                        0),
                // Nested Det(Det(s)) inside two JSON_OBJECT projections → both layers cached.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE Det(Det(s))),"
                                + " JSON_OBJECT(KEY 'b' VALUE Det(Det(s)))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":\"BOB\"}", "{\"b\":\"BOB\"}"),
                                Row.of("{\"a\":\"ALICE\"}", "{\"b\":\"ALICE\"}")),
                        4, // rows × 2 layers
                        0),
                // Nondet inside two JSON_OBJECT projections → never cached.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE Nondet(s)),"
                                + " JSON_OBJECT(KEY 'b' VALUE Nondet(s))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":\"BOB_1\"}", "{\"b\":\"BOB_2\"}"),
                                Row.of("{\"a\":\"ALICE_3\"}", "{\"b\":\"ALICE_4\"}")),
                        0,
                        4 // rows × 2 projections
                        ),
                // Outer Nondet, inner Det inside two JSON_OBJECT projections — Det cached.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE Nondet(Det(s))),"
                                + " JSON_OBJECT(KEY 'b' VALUE Nondet(Det(s)))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":\"BOB_1\"}", "{\"b\":\"BOB_2\"}"),
                                Row.of("{\"a\":\"ALICE_3\"}", "{\"b\":\"ALICE_4\"}")),
                        2, // inner Det cached
                        4),
                // Outer Det, inner Nondet → outer cache disabled by nondet operand.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE Det(Nondet(s))),"
                                + " JSON_OBJECT(KEY 'b' VALUE Det(Nondet(s)))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":\"BOB_1\"}", "{\"b\":\"BOB_2\"}"),
                                Row.of("{\"a\":\"ALICE_3\"}", "{\"b\":\"ALICE_4\"}")),
                        4, // outer Det not cached (nondet operand)
                        4),
                // Filter ↔ JSON projection share Det via unified program.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'k' VALUE Det(s))"
                                + " FROM SourceTable WHERE Det(s) = 'BOB'",
                        List.of(Row.of("{\"k\":\"BOB\"}")),
                        2,
                        0),
                // Shared inner JSON_OBJECT(KEY 'k' VALUE Det(s)) inside two outer JSON_OBJECT
                // projections — verifies CSE works when the cached node is itself a JSON
                // construction call (and validates the JSON helpers' RexLocalRef deref path
                // along the way).
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'outer1' VALUE JSON_OBJECT(KEY 'k' VALUE Det(s))),"
                                + " JSON_OBJECT(KEY 'outer2' VALUE JSON_OBJECT(KEY 'k' VALUE Det(s)))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of(
                                        "{\"outer1\":{\"k\":\"BOB\"}}",
                                        "{\"outer2\":{\"k\":\"BOB\"}}"),
                                Row.of(
                                        "{\"outer1\":{\"k\":\"ALICE\"}}",
                                        "{\"outer2\":{\"k\":\"ALICE\"}}")),
                        2,
                        0),
                // Shared inner JSON_ARRAY(Det(s)) inside two outer JSON_OBJECT projections.
                Arguments.of(
                        "SELECT JSON_OBJECT(KEY 'a' VALUE JSON_ARRAY(Det(s))),"
                                + " JSON_OBJECT(KEY 'b' VALUE JSON_ARRAY(Det(s)))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("{\"a\":[\"BOB\"]}", "{\"b\":[\"BOB\"]}"),
                                Row.of("{\"a\":[\"ALICE\"]}", "{\"b\":[\"ALICE\"]}")),
                        2,
                        0),
                // Shared inner JSON_OBJECT(KEY 'k' VALUE Det(s)) inside two JSON_ARRAY
                // projections.
                Arguments.of(
                        "SELECT JSON_ARRAY(JSON_OBJECT(KEY 'k' VALUE Det(s))),"
                                + " JSON_ARRAY(JSON_OBJECT(KEY 'k' VALUE Det(s)))"
                                + " FROM SourceTable",
                        List.of(
                                Row.of("[{\"k\":\"BOB\"}]", "[{\"k\":\"BOB\"}]"),
                                Row.of("[{\"k\":\"ALICE\"}]", "[{\"k\":\"ALICE\"}]")),
                        2,
                        0));
    }

    @Test
    void testLocalRefReuseForMixedArgs() {
        final List<Row> sourceData = List.of(Row.of("Bob"), Row.of("Alice"));
        final int callSites = 2;

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);
        CountingUpperScalarFunction.COUNT.set(0);
        NonDeterministicCountingScalarFunction.COUNT.set(0);
        CountingConcat3ScalarFunction.COUNT.set(0);

        tEnv().createTemporarySystemFunction("Det", CountingUpperScalarFunction.class);
        tEnv().createTemporarySystemFunction(
                        "Nondet", NonDeterministicCountingScalarFunction.class);
        tEnv().createTemporarySystemFunction("Concat3", CountingConcat3ScalarFunction.class);
        tEnv().executeSql("CREATE TABLE SourceTable (s STRING) WITH ('connector' = 'COLLECTION')");

        final List<Row> actual =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql(
                                        "SELECT Concat3(Det(s), Nondet(s), Det(s)),"
                                                + " Concat3(Det(s), Nondet(s), Det(s))"
                                                + " FROM SourceTable")
                                .collect());

        assertThat(actual)
                .containsExactly(
                        Row.of("BOB/BOB_1/BOB", "BOB/BOB_2/BOB"),
                        Row.of("ALICE/ALICE_3/ALICE", "ALICE/ALICE_4/ALICE"));

        assertThat(CountingUpperScalarFunction.COUNT.get()).isEqualTo(sourceData.size());
        assertThat(NonDeterministicCountingScalarFunction.COUNT.get())
                .isEqualTo(sourceData.size() * callSites);
        // Concat3 is deterministic however has non-deterministic input
        assertThat(CountingConcat3ScalarFunction.COUNT.get())
                .isEqualTo(sourceData.size() * callSites);
    }

    @Test
    void testCalcSharesSubExpressionBetweenFilterAndProjection() {
        final List<Row> sourceData =
                List.of(Row.of("Bob"), Row.of("Bob"), Row.of("Alice"), Row.of("Alice"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);
        CountingUpperScalarFunction.COUNT.set(0);

        tEnv().createTemporarySystemFunction("CountingUpper", CountingUpperScalarFunction.class);
        tEnv().executeSql("CREATE TABLE SourceTable (s STRING) WITH ('connector' = 'COLLECTION')");

        final List<Row> actual =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql(
                                        "SELECT CountingUpper(s) FROM SourceTable"
                                                + " WHERE CountingUpper(s) = 'BOB' AND CountingUpper(s) <> 'BOB2'")
                                .collect());

        assertThat(actual).containsExactly(Row.of("BOB"), Row.of("BOB"));

        // Filter and projection share via the unified RexProgram, so the UDF runs once per
        // source row regardless of how many call sites name it.
        assertThat(CountingUpperScalarFunction.COUNT.get()).isEqualTo(sourceData.size());
    }

    /**
     * Pins the conditional-guard interaction with the RexLocalRef cache across CASE, IF and IFNULL.
     * Without scoped caching the guarded operand's body is hoisted to the top of the generated
     * method and evaluated for every row, throwing on inputs the guard was meant to exclude (the
     * CASE case is a regression from TPC-DS query 34). With scoping the body stays inside its
     * branch and runs only when the guard selects it.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("inputForTestCalcGuardShortCircuit")
    void testCalcGuardShortCircuit(
            String name, String schema, List<Row> sourceData, String sql, List<Row> expected) {
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);
        tEnv().executeSql(
                        "CREATE TABLE SourceTable ("
                                + schema
                                + ") WITH ('connector' = 'COLLECTION')");

        final List<Row> actual = CollectionUtil.iteratorToList(tEnv().executeSql(sql).collect());

        assertThat(actual).containsExactlyElementsOf(expected);
    }

    static Stream<Arguments> inputForTestCalcGuardShortCircuit() {
        return Stream.of(
                // b = 0 rows must skip the THEN-branch division.
                Arguments.of(
                        "CASE",
                        "a INT, b INT",
                        List.of(
                                Row.of(10, 0),
                                Row.of(10, 2),
                                Row.of(20, 0),
                                Row.of(30, 5),
                                Row.of(40, 0)),
                        "SELECT a FROM SourceTable WHERE"
                                + " (CASE WHEN b > 0"
                                + "       THEN CAST(a AS DECIMAL(7,2)) / CAST(b AS DECIMAL(7,2))"
                                + "       ELSE NULL END) > 1.2",
                        List.of(Row.of(10), Row.of(30))),
                // ELSE-branch CAST(s AS DOUBLE) must not run when the guard is true.
                Arguments.of(
                        "IF",
                        "s STRING",
                        List.of(Row.of(""), Row.of("1.5")),
                        "SELECT IF(s IS NULL OR CHAR_LENGTH(s) = 0,"
                                + " CAST(NULL AS DOUBLE),"
                                + " CAST(s AS DOUBLE))"
                                + " FROM SourceTable",
                        List.of(Row.of((Object) null), Row.of(1.5d))),
                // IFNULL is COALESCE; null_replacement must not run as input is never NULL.
                Arguments.of(
                        "IFNULL",
                        "s STRING",
                        List.of(Row.of(""), Row.of("1.5")),
                        "SELECT IFNULL(CAST(CHAR_LENGTH(s) AS DOUBLE),"
                                + " CAST(s AS DOUBLE))"
                                + " FROM SourceTable",
                        List.of(Row.of(0.0d), Row.of(3.0d))));
    }

    @Test
    void testStructuredScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of("Bob", 42), Row.of("Alice", 12), Row.of(null, 0));

        final List<Row> sinkData =
                List.of(
                        Row.of("Bob 42", "Tyler"),
                        Row.of("Alice 12", "Tyler"),
                        Row.of("<<null>>", "Tyler"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(s STRING, i INT NOT NULL) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s1 STRING, s2 STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "StructuredScalarFunction", StructuredScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT "
                                + "  StructuredScalarFunction(StructuredScalarFunction(s, i)), "
                                + "  StructuredScalarFunction('Tyler', 27).name "
                                + "FROM SourceTable")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testInvalidCustomScalarFunction() {
        tEnv().executeSql("CREATE TABLE SinkTable(s STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction("CustomScalarFunction", CustomScalarFunction.class);
        assertThatThrownBy(
                        () ->
                                tEnv().executeSql(
                                                "INSERT INTO SinkTable SELECT CustomScalarFunction('test')")
                                        .await())
                .hasMessage(
                        "Could not find an implementation method 'eval' in class '"
                                + CustomScalarFunction.class.getName()
                                + "' for function 'CustomScalarFunction' that matches the following signature:\n"
                                + "java.lang.String eval(java.lang.String)");
    }

    @ParameterizedTest
    @MethodSource("queriesKeepingArgument")
    void testScalarFunctionKeepsArgumentInBatch(String query) {
        assertKeepsArgument(EnvironmentSettings.inBatchMode(), query);
    }

    @ParameterizedTest
    @MethodSource("queriesKeepingArgument")
    void testScalarFunctionKeepsArgumentInStreaming(String query) {
        assertKeepsArgument(EnvironmentSettings.inStreamingMode(), query);
    }

    private static Stream<String> queriesKeepingArgument() {
        return Stream.of(
                "SELECT KeepFirst(s) FROM ReusedBuffer()",
                "SELECT KeepFirst(a) FROM ReusedBuffer()",
                "SELECT KeepFirstStrings(a) FROM ReusedBuffer()",
                "SELECT KeepFirstBytes(b) FROM ReusedBuffer()",
                "SELECT KeepFirst(PassThrough(s)) FROM ReusedBuffer()",
                "SELECT KeepFirst(COALESCE(s, 'x')) FROM ReusedBuffer()",
                "SELECT LegacyKeepFirst(s) FROM ReusedBuffer()",
                "SELECT KeepFirstObject(o) FROM ReusedObject() AS T(o)");
    }

    private static void assertKeepsArgument(EnvironmentSettings settings, String query) {
        final TableEnvironment env = TableEnvironment.create(settings);
        // batch always reuses objects, streaming only with this option
        env.getConfig().set(PipelineOptions.OBJECT_REUSE, true);
        env.createTemporarySystemFunction("ReusedBuffer", ReusedBufferFunction.class);
        env.createTemporarySystemFunction("ReusedObject", ReusedObjectFunction.class);
        env.createTemporarySystemFunction("KeepFirst", KeepFirstFunction.class);
        env.createTemporarySystemFunction("KeepFirstStrings", KeepFirstStringsFunction.class);
        env.createTemporarySystemFunction("KeepFirstBytes", KeepFirstBytesFunction.class);
        env.createTemporarySystemFunction("KeepFirstObject", KeepFirstObjectFunction.class);
        env.createTemporarySystemFunction("PassThrough", PassThroughFunction.class);
        env.registerFunction("LegacyKeepFirst", new LegacyKeepFirstFunction());

        final List<Row> result = CollectionUtil.iteratorToList(env.executeSql(query).collect());

        assertThat(result).containsExactly(Row.of("aaa"), Row.of("aaa"), Row.of("aaa"));
    }

    @ParameterizedTest(name = "legacy = {0}")
    @ValueSource(booleans = {true, false})
    void testNestedScalarFunctionsPassSameObject(boolean legacy) {
        tEnv().createTemporarySystemFunction("ReusedBuffer", ReusedBufferFunction.class);
        if (legacy) {
            tEnv().registerFunction("CreateObject", new CreateObjectFunction());
            tEnv().registerFunction("IsSameObject", new IsSameObjectFunction());
        } else {
            tEnv().createTemporarySystemFunction("CreateObject", CreateObjectFunction.class);
            tEnv().createTemporarySystemFunction("IsSameObject", IsSameObjectFunction.class);
        }

        final List<Row> result =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql(
                                        "SELECT IsSameObject(CreateObject(s)) FROM ReusedBuffer()")
                                .collect());

        assertThat(result).containsExactly(Row.of(true), Row.of(true), Row.of(true));
    }

    @Test
    void testRowTableFunction() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of("1,2,3"), Row.of("2,3,4"), Row.of("3,4,5"), Row.of((String) null));

        final List<Row> sinkData =
                List.of(
                        Row.of("1,2,3", new String[] {"1", "2", "3"}),
                        Row.of("2,3,4", new String[] {"2", "3", "4"}),
                        Row.of("3,4,5", new String[] {"3", "4", "5"}));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql("CREATE TABLE SourceTable(s STRING) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s STRING, sa ARRAY<STRING> NOT NULL) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction("RowTableFunction", RowTableFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable SELECT t.s, t.sa FROM SourceTable source, "
                                + "LATERAL TABLE(RowTableFunction(source.s)) t")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testStructuredTableFunction() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of("Bob", 42), Row.of("Alice", 12), Row.of(null, 0));

        final List<Row> sinkData = List.of(Row.of("Bob", 42), Row.of("Alice", 12), Row.of(null, 0));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(s STRING, i INT NOT NULL) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s STRING, i INT NOT NULL) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "StructuredTableFunction", StructuredTableFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable SELECT t.name, t.age FROM SourceTable, LATERAL TABLE(StructuredTableFunction(s, i)) t")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @ParameterizedTest(name = "{index}: With table wrapper ({0})")
    @ValueSource(booleans = {true, false})
    void testDynamicCatalogTableFunction(final boolean withTableWrapper) throws Exception {
        final Row[] sinkData =
                new Row[] {Row.of("Test is a string"), Row.of("42"), Row.of((String) null)};
        final String catalogName = "cat";
        final String databaseName = "db";
        final String simpleFunctionName = "DynamicTableFunction";
        final String functionNameWithDb = databaseName + "." + simpleFunctionName;
        final String fullFunctionName = catalogName + "." + functionNameWithDb;

        TestCollectionTableFactory.reset();

        Configuration configuration = new Configuration();
        configuration.setString("type", "generic_in_memory");
        tEnv().createCatalog(catalogName, CatalogDescriptor.of(catalogName, configuration));
        tEnv().getCatalog(catalogName)
                .get()
                .createDatabase(
                        databaseName,
                        new CatalogDatabaseImpl(new HashMap<>(), databaseName),
                        false);
        tEnv().createFunction(fullFunctionName, DynamicTableFunction.class);
        tEnv().useCatalog(catalogName);
        tEnv().useDatabase(databaseName);
        tEnv().executeSql("CREATE TABLE SinkTable(s STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT T1.s FROM "
                                + getTableFunctionAsTable(
                                        simpleFunctionName, "'Test'", withTableWrapper)
                                + " AS T1(s) "
                                + "UNION ALL "
                                + "SELECT CAST(T2.i AS STRING) FROM "
                                + getTableFunctionAsTable(
                                        functionNameWithDb, "42", withTableWrapper)
                                + " AS T2(i)"
                                + "UNION ALL "
                                + "SELECT CAST(T3.i AS STRING) FROM "
                                + getTableFunctionAsTable(
                                        fullFunctionName, "CAST(NULL AS INT)", withTableWrapper)
                                + " AS T3(i)")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).containsExactlyInAnyOrder(sinkData);
    }

    @Test
    void testNamedArgumentsTableFunction() throws Exception {
        final Row[] sinkData = new Row[] {Row.of("str1, str2")};

        TestCollectionTableFactory.reset();

        tEnv().executeSql("CREATE TABLE SinkTable(s STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createFunction("NamedArgumentsTableFunction", NamedArgumentsTableFunction.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT T1.s FROM TABLE(NamedArgumentsTableFunction(in2 => 'str2', in1 => 'str1')) AS T1(s) ")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).containsExactlyInAnyOrder(sinkData);
    }

    @Test
    void testNamedArgumentsTableFunctionWithOptionalArguments() throws Exception {
        final Row[] sinkData = new Row[] {Row.of("null, str2")};

        TestCollectionTableFactory.reset();

        tEnv().executeSql("CREATE TABLE SinkTable(s STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createFunction(
                        "NamedArgumentsTableFunctionWithOptionalArguments",
                        NamedArgumentsTableFunctionWithOptionalArguments.class);
        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT T1.s FROM TABLE(NamedArgumentsTableFunctionWithOptionalArguments(in2 => 'str2')) AS T1(s)")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).containsExactlyInAnyOrder(sinkData);
    }

    @Test
    void testNamedArgumentsScalarFunction() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of(1, 2, "str1"), Row.of(3, 4, "str2"), Row.of(5, 6, "str3"));

        final List<Row> sinkData =
                List.of(Row.of(1, 2, "1: 2"), Row.of(3, 4, "3: 4"), Row.of(5, 6, "5: 6"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE TestTable(i1 INT NOT NULL, i2 INT NOT NULL, s1 STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "NamedArgumentsScalarFunction", NamedArgumentsScalarFunction.class);
        tEnv().executeSql(
                        "INSERT INTO TestTable SELECT"
                                + " i1, i2,"
                                + " NamedArgumentsScalarFunction(in2 => i2, in1 => i1) as s1 FROM TestTable")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testNamedParametersScalarFunctionWithOverloadedMethod() throws Exception {
        final List<Row> sourceData =
                List.of(Row.of(1, 2, "str1"), Row.of(3, 4, "str2"), Row.of(5, 6, "str3"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE TestTable(i1 INT NOT NULL, i2 INT NOT NULL, s1 STRING) WITH ('connector' = 'COLLECTION')");
        tEnv().createTemporarySystemFunction(
                        "NamedArgumentsScalarFunction",
                        NamedArgumentsWithOverloadedScalarFunction.class);

        assertThatThrownBy(
                        () ->
                                tEnv().executeSql(
                                                "INSERT INTO TestTable SELECT"
                                                        + " i1, i2,"
                                                        + " NamedArgumentsScalarFunction(in2 => i2, in1 => i1) as s1 FROM TestTable")
                                        .await())
                .hasMessageContaining(
                        "SQL validation failed. Unsupported function signature. Function must not be overloaded or use varargs.");
    }

    @Test
    void testNamedArgumentsScalarFunctionWithOptionalArguments() throws Exception {
        final List<Row> sinkData = List.of(Row.of("s1: null", "null: s2", "s1: s2", "null: null"));
        TestCollectionTableFactory.reset();

        tEnv().executeSql(
                        "CREATE TABLE TestTable(s1 STRING, s2 STRING, s3 STRING, s4 STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "NamedArgumentsScalarFunctionWithOptionalArguments",
                        NamedArgumentsScalarFunctionWithOptionalArguments.class);
        tEnv().executeSql(
                        "INSERT INTO TestTable SELECT"
                                + " NamedArgumentsScalarFunctionWithOptionalArguments(in1 => 's1') as s1,"
                                + " NamedArgumentsScalarFunctionWithOptionalArguments(in2 => 's2') as s2,"
                                + " NamedArgumentsScalarFunctionWithOptionalArguments(in1 => 's1', in2 => 's2') as s3,"
                                + " NamedArgumentsScalarFunctionWithOptionalArguments() as s4")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testNamedArgumentAggregateFunction() throws Exception {
        final List<Row> sourceData =
                List.of(
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "a", "b", 1, 2),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "c", "d", 33, 44),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:32"), "e", "f", 5, 6),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:32"), "gg", "hh", 7, 88));

        final List<Row> sinkData = List.of(Row.of("a: b", "b: a"), Row.of("gg: hh", "hh: gg"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(ts TIMESTAMP(3), s1 STRING, s2 STRING, i1 INT, i2 INT, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) "
                                + "WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s1 STRING, s2 STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "NamedArgumentAggregateFunction", NamedArgumentAggregateFunction.class);

        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT NamedArgumentAggregateFunction(in2 => s2, in1 => s1),"
                                + "NamedArgumentAggregateFunction(in1 => s2, in2 => s1)"
                                + "FROM SourceTable "
                                + "GROUP BY TUMBLE(ts, INTERVAL '1' SECOND)")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testNamedArgumentAggregateFunctionWithOptionalArguments() throws Exception {
        final List<Row> sourceData =
                List.of(
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "a", "b", 1, 2),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "c", "d", 33, 44),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:32"), "e", "f", 5, 6),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:32"), "gg", "hh", 7, 88));

        final List<Row> sinkData =
                List.of(Row.of("a: null", "null: b"), Row.of("gg: null", "null: hh"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(ts TIMESTAMP(3), s1 STRING, s2 STRING, i1 INT, i2 INT, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) "
                                + "WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s1 STRING, s2 STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "NamedArgumentAggregateFunctionWithOptionalArguments",
                        NamedArgumentAggregateFunctionWithOptionalArguments.class);

        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT NamedArgumentAggregateFunctionWithOptionalArguments(in1 => s1), "
                                + "NamedArgumentAggregateFunctionWithOptionalArguments(in2 => s2) "
                                + "FROM SourceTable "
                                + "GROUP BY TUMBLE(ts, INTERVAL '1' SECOND)")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    public void testInvalidUseOfScalarFunction() {
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s BIGINT NOT NULL) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "PrimitiveScalarFunction", PrimitiveScalarFunction.class);
        assertThatThrownBy(
                        () ->
                                tEnv().executeSql(
                                                "INSERT INTO SinkTable "
                                                        + "SELECT * FROM TABLE(PrimitiveScalarFunction(1, 2, '3'))"))
                .hasMessageContaining(
                        "SQL validation failed. Function 'PrimitiveScalarFunction' cannot be used as a table function.");
    }

    @Test
    void testInvalidUseOfSystemScalarFunction() {
        tEnv().executeSql("CREATE TABLE SinkTable(s STRING) WITH ('connector' = 'COLLECTION')");

        assertThatThrownBy(
                        () ->
                                tEnv().explainSql(
                                                "INSERT INTO SinkTable "
                                                        + "SELECT * FROM TABLE(MD5('3'))"))
                .hasMessageContaining("Argument must be a table function: MD5");
    }

    @Test
    void testInvalidUseOfTableFunction() {
        TestCollectionTableFactory.reset();

        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s ROW<s STRING, sa ARRAY<STRING> NOT NULL>) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction("RowTableFunction", RowTableFunction.class);

        assertThatThrownBy(
                        () ->
                                tEnv().explainSql(
                                                "INSERT INTO SinkTable "
                                                        + "SELECT RowTableFunction('test')"))
                .hasMessageContaining("Cannot call table function here: 'RowTableFunction'");
    }

    @Test
    void testAggregateFunction() throws Exception {
        final List<Row> sourceData =
                List.of(
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "Bob"),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "Alice"),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), null),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:30"), "Jonathan"),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:32"), "Bob"),
                        Row.of(LocalDateTime.parse("2007-12-03T10:15:32"), "Alice"));

        final List<Row> sinkData =
                List.of(
                        Row.of(
                                "Jonathan",
                                "Alice=(Alice, 5), Bob=(Bob, 3), Jonathan=(Jonathan, 8)"),
                        Row.of("Alice", "Alice=(Alice, 5), Bob=(Bob, 3)"));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(ts TIMESTAMP(3), s STRING, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) "
                                + "WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s1 STRING, s2 STRING) WITH ('connector' = 'COLLECTION')");

        tEnv().createTemporarySystemFunction(
                        "LongestStringAggregateFunction", LongestStringAggregateFunction.class);
        tEnv().createTemporarySystemFunction(
                        "RawMapViewAggregateFunction", RawMapViewAggregateFunction.class);

        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT LongestStringAggregateFunction(s), RawMapViewAggregateFunction(s) "
                                + "FROM SourceTable "
                                + "GROUP BY TUMBLE(ts, INTERVAL '1' SECOND)")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testLookupTableFunction() throws ExecutionException, InterruptedException {
        testLookupTableFunctionBase(LookupTableFunction.class.getName());
    }

    @Test
    void testLookupTableFunctionWithHintLevel1() throws ExecutionException, InterruptedException {
        testLookupTableFunctionBase(LookupTableWithHintLevel1Function.class.getName());
    }

    @Test
    void testLookupTableFunctionWithoutHintLevel0()
            throws ExecutionException, InterruptedException {
        testLookupTableFunctionBase(LookupTableWithoutHintLevel0Function.class.getName());
    }

    @Test
    void testLookupTableFunctionWithoutHintLevel1()
            throws ExecutionException, InterruptedException {
        testLookupTableFunctionBase(LookupTableWithoutHintLevel1Function.class.getName());
    }

    private void testLookupTableFunctionBase(String lookupTableFunctionClassName)
            throws ExecutionException, InterruptedException {
        final List<Row> sourceData = List.of(Row.of("Bob"), Row.of("Alice"));

        final List<Row> sinkData =
                List.of(
                        Row.of("Bob", new byte[0]),
                        Row.of("Bob", new byte[] {66, 111, 98}),
                        Row.of("Alice", new byte[0]),
                        Row.of("Alice", new byte[] {65, 108, 105, 99, 101}));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable1("
                                + "  s STRING, "
                                + "  proctime AS PROCTIME()"
                                + ")"
                                + "WITH ("
                                + "  'connector' = 'COLLECTION'"
                                + ")");

        tEnv().executeSql(
                        "CREATE TABLE SourceTable2("
                                + "  s STRING,"
                                + "  b BYTES"
                                + ")"
                                + "WITH ("
                                + "  'connector' = 'values',"
                                + "  'lookup-function-class' = '"
                                + lookupTableFunctionClassName
                                + "'"
                                + ")");

        tEnv().executeSql(
                        "CREATE TABLE SinkTable(s STRING, b BYTES) WITH ('connector' = 'COLLECTION')");

        tEnv().executeSql(
                        "INSERT INTO SinkTable "
                                + "SELECT SourceTable1.s, SourceTable2.b "
                                + "FROM SourceTable1 "
                                + "JOIN SourceTable2 FOR SYSTEM_TIME AS OF SourceTable1.proctime"
                                + "  ON SourceTable1.s = SourceTable2.s")
                .await();

        assertThat(TestCollectionTableFactory.getResult()).isEqualTo(sinkData);
    }

    @Test
    void testSpecializedFunction() {
        final List<Row> sourceData =
                List.of(
                        Row.of("Bob", 1, new BigDecimal("123.45")),
                        Row.of("Alice", 2, new BigDecimal("123.456")));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable("
                                + "  s STRING, "
                                + "  i INT,"
                                + "  d DECIMAL(6, 3)"
                                + ")"
                                + "WITH ("
                                + "  'connector' = 'COLLECTION'"
                                + ")");

        tEnv().createTemporarySystemFunction("TypeOfScalarFunction", TypeOfScalarFunction.class);

        final TableResult result =
                tEnv().executeSql(
                                "SELECT "
                                        + "  TypeOfScalarFunction('LITERAL'), "
                                        + "  TypeOfScalarFunction(s), "
                                        + "  TypeOfScalarFunction(i), "
                                        + "  TypeOfScalarFunction(d) "
                                        + "FROM SourceTable");

        final List<Row> actual = CollectionUtil.iteratorToList(result.collect());
        final List<Row> expected =
                List.of(
                        Row.of("CHAR(7) NOT NULL", "STRING", "INT", "DECIMAL(6, 3)"),
                        Row.of("CHAR(7) NOT NULL", "STRING", "INT", "DECIMAL(6, 3)"));
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void testSpecializedFunctionWithExpressionEvaluation() {
        final List<Row> sourceData =
                List.of(
                        Row.of("Bob", new Integer[] {1, 2, 3}, new BigDecimal("123.000")),
                        Row.of("Bob", new Integer[] {4, 5, 6}, new BigDecimal("123.456")),
                        Row.of("Alice", new Integer[] {1, 2, 3}, null),
                        Row.of("Alice", null, new BigDecimal("123.456")));

        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable("
                                + "  s STRING, "
                                + "  a ARRAY<INT>,"
                                + "  d DECIMAL(6, 3)"
                                + ")"
                                + "WITH ("
                                + "  'connector' = 'COLLECTION'"
                                + ")");

        tEnv().createTemporarySystemFunction(
                        "RowEqualityScalarFunction", RowEqualityScalarFunction.class);

        final TableResult result =
                tEnv().executeSql(
                                "SELECT "
                                        + "  s, "
                                        + "  RowEqualityScalarFunction((a, d), (a, 123.456)), "
                                        + "  RowEqualityScalarFunction((a, 123.456), (a, d))"
                                        + "FROM SourceTable");

        final List<Row> actual = CollectionUtil.iteratorToList(result.collect());
        final List<Row> expected =
                List.of(
                        Row.of("Bob", null, null),
                        Row.of(
                                "Bob",
                                Row.of(new Long[] {4L, 5L, 6L}, 123.456),
                                Row.of(new Long[] {4L, 5L, 6L}, 123.456)),
                        Row.of("Alice", null, null),
                        Row.of("Alice", Row.of(null, 123.456), Row.of(null, 123.456)));
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void testTimestampNotNull() {
        List<Row> sourceData = List.of(Row.of(1), Row.of(2));
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(i INT, ts AS CAST(LOCALTIMESTAMP AS TIMESTAMP(3)), WATERMARK FOR ts AS ts) "
                                + "WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql("CREATE FUNCTION MyYear AS '" + MyYear.class.getName() + "'");
        CollectionUtil.iteratorToList(
                tEnv().executeSql("SELECT MyYear(ts) FROM SourceTable").collect());
    }

    @Test
    void testIsNullType() {
        List<Row> sourceData = List.of(Row.of(1), Row.of((Object) null));
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql("CREATE TABLE SourceTable(i INT) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql("CREATE FUNCTION BoolToInt AS '" + BoolToInt.class.getName() + "'");
        CollectionUtil.iteratorToList(
                tEnv().executeSql(
                                "SELECT BoolToInt(i is null), BoolToInt(i is not null) FROM SourceTable")
                        .collect());
    }

    @Test
    void testWithBoolNotNullTypeHint() {
        List<Row> sourceData = List.of(Row.of(1, 2), Row.of(2, 3));
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(x INT NOT NULL,y INT) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql("CREATE FUNCTION BoolEcho AS '" + BoolEcho.class.getName() + "'");
        CollectionUtil.iteratorToList(
                tEnv().executeSql("SELECT BoolEcho(x=1 and y is null) FROM SourceTable").collect());
    }

    @Test
    void testUsingAddJar() throws Exception {
        tEnv().executeSql(String.format("ADD JAR '%s'", jarPath));

        TableResult tableResult = tEnv().executeSql("SHOW JARS");
        assertThat(
                        CollectionUtil.iteratorToList(tableResult.collect())
                                .equals(
                                        Collections.singletonList(
                                                Row.of(new Path(jarPath).getPath()))))
                .isTrue();

        testUserDefinedFunctionByUsingJar(
                env ->
                        env.executeSql(
                                String.format(
                                        "create function lowerUdf as '%s' LANGUAGE JAVA",
                                        udfClassName)),
                "drop function lowerUdf");
    }

    @Test
    void testUdfWithMultiLocalVariables() {
        List<Row> sourceData = List.of(Row.of(1L, 2L), Row.of(2L, 3L));
        TestCollectionTableFactory.reset();
        TestCollectionTableFactory.initData(sourceData);

        tEnv().executeSql(
                        "CREATE TABLE SourceTable(x BIGINT, y BIGINT) WITH ('connector' = 'COLLECTION')");
        tEnv().executeSql(
                        "CREATE FUNCTION MultiLocalVariables AS '"
                                + MultiLocalVariableBlocksClass.class.getName()
                                + "'");

        List<Row> actualRows =
                CollectionUtil.iteratorToList(
                        tEnv().executeSql("SELECT MultiLocalVariables(x, y) FROM SourceTable")
                                .collect());
        assertThat(actualRows).isEqualTo(List.of(Row.of(2L), Row.of(6L)));
    }

    // --------------------------------------------------------------------------------------------
    // Test functions
    // --------------------------------------------------------------------------------------------

    /** A function to convert boolean to int. */
    public static class BoolToInt extends ScalarFunction {
        public int eval(boolean b) {
            return b ? 1 : 0;
        }
    }

    /** A YEAR function that takes a NOT NULL parameter. */
    public static class MyYear extends ScalarFunction {
        public int eval(@DataTypeHint("TIMESTAMP(3) NOT NULL") LocalDateTime timestamp) {
            return timestamp.getYear();
        }
    }

    /** Function that takes and returns primitives. */
    public static class PrimitiveScalarFunction extends ScalarFunction {
        public long eval(int i, long l, String s) {
            return i + l + s.length();
        }
    }

    /** Function that takes and returns rows. */
    public static class RowScalarFunction extends ScalarFunction {
        public @DataTypeHint("ROW<f0 INT, f1 STRING>") Row eval(
                @DataTypeHint("ROW<f0 INT, f1 STRING>") Row row) {
            return row;
        }
    }

    /** Scalar function with argument hint. */
    public static class NamedArgumentsScalarFunction extends ScalarFunction {
        @FunctionHint(
                output = @DataTypeHint("STRING"),
                arguments = {
                    @ArgumentHint(name = "in1", type = @DataTypeHint("int")),
                    @ArgumentHint(name = "in2", type = @DataTypeHint("int"))
                })
        public String eval(Integer arg1, Integer arg2) {
            return (arg1 + ": " + arg2);
        }
    }

    /** Scalar function with overloaded functions and arguments declared. */
    public static class NamedArgumentsWithOverloadedScalarFunction extends ScalarFunction {
        @FunctionHint(
                output = @DataTypeHint("STRING"),
                arguments = {
                    @ArgumentHint(name = "in1", type = @DataTypeHint("int")),
                    @ArgumentHint(name = "in2", type = @DataTypeHint("int"))
                })
        public String eval(Integer arg1, Integer arg2) {
            return (arg1 + ": " + arg2);
        }

        @FunctionHint(
                output = @DataTypeHint("STRING"),
                arguments = {
                    @ArgumentHint(name = "in1", type = @DataTypeHint("string")),
                    @ArgumentHint(name = "in2", type = @DataTypeHint("string"))
                })
        public String eval(String arg1, String arg2) {
            return (arg1 + ":" + arg2);
        }
    }

    /** Function with optional arguments. */
    public static class NamedArgumentsScalarFunctionWithOptionalArguments extends ScalarFunction {
        @FunctionHint(
                output = @DataTypeHint("STRING"),
                arguments = {
                    @ArgumentHint(name = "in1", type = @DataTypeHint("STRING"), isOptional = true),
                    @ArgumentHint(name = "in2", type = @DataTypeHint("STRING"), isOptional = true)
                })
        public String eval(String arg1, String arg2) {
            return (arg1 + ": " + arg2);
        }
    }

    /** Function that is overloaded and takes use of annotations. */
    public static class ComplexScalarFunction extends ScalarFunction {
        public String eval(
                @DataTypeHint(inputGroup = InputGroup.ANY) Object o, java.sql.Timestamp t) {
            return StringUtils.arrayAwareToString(o) + "+" + t.toString();
        }

        public @DataTypeHint("DECIMAL(5, 2)") BigDecimal eval() {
            return new BigDecimal("123.4"); // 1 digit is missing
        }

        public @DataTypeHint("RAW") ByteBuffer eval(byte[] bytes) {
            if (bytes == null) {
                return null;
            }
            return ByteBuffer.wrap(bytes);
        }
    }

    /** A function that returns either STRING or RAW type depending on a literal. */
    public static class RawLiteralScalarFunction extends ScalarFunction {
        public Object eval(DayOfWeek dayOfWeek, Boolean asString) {
            if (dayOfWeek == null) {
                return null;
            }
            if (asString) {
                return dayOfWeek.toString();
            }
            return dayOfWeek;
        }

        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            final DataType dayOfWeekDataType =
                    DataTypes.RAW(DayOfWeek.class).toDataType(typeFactory);
            return TypeInference.newBuilder()
                    .typedArguments(dayOfWeekDataType, DataTypes.BOOLEAN().notNull())
                    .outputTypeStrategy(
                            (callContext -> {
                                final boolean asString =
                                        callContext
                                                .getArgumentValue(1, Boolean.class)
                                                .orElse(false);
                                if (asString) {
                                    return Optional.of(DataTypes.STRING());
                                }
                                return Optional.of(dayOfWeekDataType);
                            }))
                    .build();
        }
    }

    /** Deterministic function with a counter. */
    public static class CountingUpperScalarFunction extends ScalarFunction {
        public static final AtomicInteger COUNT = new AtomicInteger();

        public String eval(String s) {
            COUNT.incrementAndGet();
            return s == null ? null : s.toUpperCase();
        }
    }

    /** Deterministic function with a counter and 3 args. */
    public static class CountingConcat3ScalarFunction extends ScalarFunction {
        public static final AtomicInteger COUNT = new AtomicInteger();

        public String eval(String a, String b, String c) {
            COUNT.incrementAndGet();
            return a + "/" + b + "/" + c;
        }
    }

    /** Non-deterministic function with a counter. */
    public static class NonDeterministicCountingScalarFunction extends ScalarFunction {
        public static final AtomicInteger COUNT = new AtomicInteger();

        public String eval(String s) {
            final int count = COUNT.incrementAndGet();
            return s == null ? null : s.toUpperCase() + "_" + count;
        }

        @Override
        public boolean isDeterministic() {
            return false;
        }
    }

    /** Function that has a custom type inference that is broader than the actual implementation. */
    public static class CustomScalarFunction extends ScalarFunction {
        public Integer eval(Integer... args) {
            for (Integer o : args) {
                if (o != null) {
                    return o;
                }
            }
            return null;
        }

        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .outputTypeStrategy(TypeStrategies.argument(0))
                    .build();
        }
    }

    /** Function for testing variable arguments. */
    @SuppressWarnings("unused")
    public static class VarArgScalarFunction extends ScalarFunction {
        public String eval(Integer... i) {
            return "(INT...)";
        }

        public String eval(String s, Integer... i2) {
            return "(STRING, INT...)";
        }
    }

    /** Emits strings that share one buffer, like a source that reuses its memory. */
    @FunctionHint(
            output =
                    @DataTypeHint(
                            value = "ROW<s STRING, a ARRAY<STRING>, b ARRAY<BYTES>>",
                            bridgedTo = RowData.class))
    public static class ReusedBufferFunction extends TableFunction<RowData> {
        public void eval() {
            final byte[] buffer = new byte[3];
            for (String s : List.of("aaa", "bbb", "ccc")) {
                System.arraycopy(s.getBytes(StandardCharsets.UTF_8), 0, buffer, 0, buffer.length);
                final StringData reused = StringData.fromBytes(buffer);
                collect(
                        GenericRowData.of(
                                reused,
                                new GenericArrayData(new StringData[] {reused}),
                                new GenericArrayData(new byte[][] {buffer})));
            }
        }
    }

    /** Returns the argument of the first call. */
    public static class KeepFirstFunction extends ScalarFunction {
        private StringData first;

        public @DataTypeHint("STRING") StringData eval(@DataTypeHint("STRING") StringData s) {
            if (first == null) {
                first = s;
            }
            return first;
        }

        public @DataTypeHint("STRING") StringData eval(
                @DataTypeHint("ARRAY<STRING>") StringData[] array) {
            return eval(array[0]);
        }
    }

    /** Returns the argument of the first call, for the old type extraction. */
    public static class LegacyKeepFirstFunction extends ScalarFunction {
        private StringData first;

        public String eval(StringData s) {
            if (first == null) {
                first = s;
            }
            // toString() would cache the value of the first call
            return new String(first.toBytes(), StandardCharsets.UTF_8);
        }
    }

    /** Returns the first element of the first array. */
    public static class KeepFirstStringsFunction extends ScalarFunction {
        private String[] first;

        public String eval(String[] array) {
            if (first == null) {
                first = array;
            }
            return first[0];
        }
    }

    /** Returns the first element of the first array. */
    public static class KeepFirstBytesFunction extends ScalarFunction {
        private byte[] first;

        public String eval(@DataTypeHint("ARRAY<BYTES>") byte[][] array) {
            if (first == null) {
                first = array[0];
            }
            return new String(first, StandardCharsets.UTF_8);
        }
    }

    /** Returns its argument. */
    public static class PassThroughFunction extends ScalarFunction {
        public @DataTypeHint("STRING") StringData eval(@DataTypeHint("STRING") StringData s) {
            return s;
        }
    }

    /** Emits the same object for each row. */
    @FunctionHint(output = @DataTypeHint(value = "RAW", bridgedTo = String[].class))
    public static class ReusedObjectFunction extends TableFunction<String[]> {
        public void eval() {
            final String[] reused = new String[1];
            for (String s : List.of("aaa", "bbb", "ccc")) {
                reused[0] = s;
                collect(reused);
            }
        }
    }

    /** Returns the content of the first object. */
    public static class KeepFirstObjectFunction extends ScalarFunction {
        private String[] first;

        public String eval(@DataTypeHint(value = "RAW", bridgedTo = String[].class) String[] o) {
            if (first == null) {
                first = o;
            }
            return first[0];
        }
    }

    /** Creates an object and remembers it for {@link IsSameObjectFunction}. */
    public static class CreateObjectFunction extends ScalarFunction {
        private static volatile StringBuilder last;

        public @DataTypeHint(value = "RAW", bridgedTo = StringBuilder.class) StringBuilder eval(
                String s) {
            last = new StringBuilder(s);
            return last;
        }
    }

    /** Checks that the argument is the object created by {@link CreateObjectFunction}. */
    public static class IsSameObjectFunction extends ScalarFunction {
        public boolean eval(
                @DataTypeHint(value = "RAW", bridgedTo = StringBuilder.class) StringBuilder o) {
            return o == CreateObjectFunction.last;
        }
    }

    /** Function that returns a row. */
    @FunctionHint(output = @DataTypeHint("ROW<s STRING, sa ARRAY<STRING> NOT NULL>"))
    public static class RowTableFunction extends TableFunction<Row> {
        public void eval(String s) {
            if (s == null) {
                collect(null);
            } else {
                collect(Row.of(s, s.split(",")));
            }
        }
    }

    /** Function that returns a string or integer. */
    public static class DynamicTableFunction extends TableFunction<Object> {
        @FunctionHint(output = @DataTypeHint("STRING"))
        public void eval(String s) {
            if (s == null) {
                fail("unknown failure");
            } else {
                collect(s + " is a string");
            }
        }

        @FunctionHint(output = @DataTypeHint("INT"))
        public void eval(Integer i) {
            if (i == null) {
                collect(null);
            } else {
                collect(i);
            }
        }
    }

    /** Function that returns a string or integer. */
    public static class NamedArgumentsTableFunction extends TableFunction<Object> {
        @FunctionHint(
                input = {@DataTypeHint("STRING"), @DataTypeHint("STRING")},
                output = @DataTypeHint("STRING"),
                argumentNames = {"in1", "in2"})
        public void eval(String arg1, String arg2) {
            collect(arg1 + ", " + arg2);
        }
    }

    /** Function that returns a string or integer. */
    public static class NamedArgumentsTableFunctionWithOptionalArguments
            extends TableFunction<Object> {
        @FunctionHint(
                arguments = {
                    @ArgumentHint(type = @DataTypeHint("STRING"), name = "in1", isOptional = true),
                    @ArgumentHint(type = @DataTypeHint("STRING"), name = "in2", isOptional = true)
                },
                output = @DataTypeHint("STRING"))
        public void eval(String arg1, String arg2) {
            collect(arg1 + ", " + arg2);
        }
    }

    /**
     * Function that returns which method has been called.
     *
     * <p>{@code f(NULL)} is determined by alphabetical method signature order.
     */
    @SuppressWarnings("unused")
    public static class ClassNameScalarFunction extends ScalarFunction {

        public String eval(Integer i) {
            return "Integer";
        }

        public String eval(Boolean b) {
            return "Boolean";
        }

        public String eval(String s) {
            return "String";
        }
    }

    /** Function that returns which method has been called including {@code unknown}. */
    @SuppressWarnings("unused")
    public static class ClassNameOrUnknownScalarFunction extends ClassNameScalarFunction {

        public String eval(@DataTypeHint("NULL") Object o) {
            return "<<unknown>>";
        }
    }

    /** Function that returns which method has been called but with default input type inference. */
    @SuppressWarnings("unused")
    public static class WildcardClassNameScalarFunction extends ClassNameScalarFunction {

        public String eval(Object o) {
            return "Object";
        }

        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .outputTypeStrategy(TypeStrategies.explicit(DataTypes.STRING()))
                    .build();
        }
    }

    /** Function that creates and consumes structured types. */
    public static class StructuredScalarFunction extends ScalarFunction {
        public StructuredUser eval(String name, int age) {
            if (name == null) {
                return null;
            }
            return new StructuredUser(name, age);
        }

        public String eval(StructuredUser user) {
            if (user == null) {
                return "<<null>>";
            }
            return user.toString();
        }
    }

    /** Table function that returns a structured type. */
    public static class StructuredTableFunction extends TableFunction<StructuredUser> {
        public void eval(String name, int age) {
            if (name == null) {
                collect(null);
            }
            collect(new StructuredUser(name, age));
        }
    }

    /** Example POJO for structured type. */
    public static class StructuredUser {
        public final String name;
        public final int age;

        public StructuredUser(String name, int age) {
            this.name = name;
            this.age = age;
        }

        @Override
        public String toString() {
            return name + " " + age;
        }
    }

    /** Function that aggregates strings and finds the longest string. */
    @FunctionHint(accumulator = @DataTypeHint("ROW<longestString STRING>"))
    public static class LongestStringAggregateFunction extends AggregateFunction<String, Row> {

        @Override
        public Row createAccumulator() {
            return Row.of((String) null);
        }

        public void accumulate(Row acc, String value) {
            if (value == null) {
                return;
            }
            final String longestString = (String) acc.getField(0);
            if (longestString == null || longestString.length() < value.length()) {
                acc.setField(0, value);
            }
        }

        @Override
        public String getValue(Row acc) {
            return (String) acc.getField(0);
        }
    }

    /** Function that aggregates strings and finds the longest string. */
    public static class NamedArgumentAggregateFunction extends AggregateFunction<String, Row> {

        @Override
        public Row createAccumulator() {
            return Row.of((String) null);
        }

        @FunctionHint(
                input = {@DataTypeHint("STRING"), @DataTypeHint("STRING")},
                output = @DataTypeHint("STRING"),
                argumentNames = {"in1", "in2"},
                accumulator = @DataTypeHint("ROW<longestString STRING>"))
        public void accumulate(Row acc, String arg1, String arg2) {
            if (arg1 == null || arg2 == null) {
                return;
            }
            String value = arg1 + ": " + arg2;
            final String longestString = (String) acc.getField(0);
            if (longestString == null || longestString.length() < value.length()) {
                acc.setField(0, value);
            }
        }

        @Override
        public String getValue(Row acc) {
            return (String) acc.getField(0);
        }
    }

    /** Function that aggregates strings and finds the longest string. */
    public static class NamedArgumentAggregateFunctionWithOptionalArguments
            extends AggregateFunction<String, Row> {

        @Override
        public Row createAccumulator() {
            return Row.of((String) null);
        }

        @FunctionHint(
                output = @DataTypeHint("STRING"),
                arguments = {
                    @ArgumentHint(name = "in1", type = @DataTypeHint("STRING"), isOptional = true),
                    @ArgumentHint(name = "in2", type = @DataTypeHint("STRING"), isOptional = true)
                },
                accumulator = @DataTypeHint("ROW<longestString STRING>"))
        public void accumulate(Row acc, String arg1, String arg2) {
            String value = arg1 + ": " + arg2;
            final String longestString = (String) acc.getField(0);
            if (longestString == null || longestString.length() < value.length()) {
                acc.setField(0, value);
            }
        }

        @Override
        public String getValue(Row acc) {
            return (String) acc.getField(0);
        }
    }

    /** Aggregate function that tests raw types in map views. */
    public static class RawMapViewAggregateFunction
            extends AggregateFunction<String, RawMapViewAggregateFunction.AccWithRawView> {

        /** POJO is invalid and needs to be treated as raw type. */
        public static class RawPojo {
            public String a;
            public int b;

            public RawPojo(String s) {
                this.a = s;
                this.b = s.length();
            }

            @Override
            public String toString() {
                return "(" + a + ", " + b + ')';
            }
        }

        /** Accumulator with view that maps to raw type. */
        public static class AccWithRawView {
            @DataTypeHint(allowRawGlobally = HintFlag.TRUE)
            public MapView<String, RawPojo> view = new MapView<>();
        }

        @Override
        public AccWithRawView createAccumulator() {
            return new AccWithRawView();
        }

        public void accumulate(AccWithRawView acc, String value) throws Exception {
            if (value != null) {
                acc.view.put(value, new RawPojo(value));
            }
        }

        @Override
        public String getValue(AccWithRawView acc) {
            return acc.view.getMap().entrySet().stream()
                    .map(Objects::toString)
                    .sorted()
                    .collect(Collectors.joining(", "));
        }
    }

    /**
     * Synchronous table function that uses regular type inference for {@link LookupTableSource}.
     */
    @DataTypeHint("ROW<s STRING, b BYTES>")
    public static class LookupTableFunction extends TableFunction<Object> {
        public void eval(@DataTypeHint("STRING") StringData s) {
            collect(Row.of(s.toString(), new byte[0]));
            collect(Row.of(s.toString(), s.toBytes()));
        }
    }

    /**
     * Synchronous table function for {@link LookupTableSource} and inherits {@link TableFunction}
     * at multiple levels.
     */
    public static class LookupTableWithHintLevel1Function extends LookupTableFunction {
        public void eval(@DataTypeHint("STRING") StringData s) {
            super.eval(s);
        }
    }

    /** This is an empty synchronous table function. */
    private static class LookupTableLevel0Function<T> extends TableFunction<T> {}

    /**
     * Synchronous table function that uses {@link RowData} type for {@link LookupTableSource} and
     * inherits {@link TableFunction} at multiple levels.
     */
    public static class LookupTableWithoutHintLevel1Function
            extends LookupTableLevel0Function<RowData> {
        public void eval(@DataTypeHint("STRING") StringData s) {
            collect(GenericRowData.of(StringData.fromString(s.toString()), new byte[0]));
            collect(GenericRowData.of(StringData.fromString(s.toString()), s.toBytes()));
        }
    }

    /**
     * Synchronous table function that uses {@link RowData} type for {@link LookupTableSource} and
     * inherits {@link TableFunction} at one level.
     */
    public static class LookupTableWithoutHintLevel0Function extends TableFunction<RowData> {
        public void eval(@DataTypeHint("STRING") StringData s) {
            collect(GenericRowData.of(StringData.fromString(s.toString()), new byte[0]));
            collect(GenericRowData.of(StringData.fromString(s.toString()), s.toBytes()));
        }
    }

    /** A specialized "compile time" function for returning the argument's data type. */
    public static class TypeOfScalarFunction extends ScalarFunction implements SpecializedFunction {

        private final String typeString;

        public TypeOfScalarFunction() {
            this("UNKNOWN");
        }

        public TypeOfScalarFunction(String typeString) {
            this.typeString = typeString;
        }

        @SuppressWarnings("unused")
        public String eval(@DataTypeHint(inputGroup = InputGroup.ANY) Object unused) {
            return typeString;
        }

        @Override
        public TypeOfScalarFunction specialize(SpecializedContext context) {
            final List<DataType> dataTypes = context.getCallContext().getArgumentDataTypes();
            return new TypeOfScalarFunction(dataTypes.get(0).toString());
        }
    }

    /** A specialized "compile time" function for evaluating expressions. */
    public static class RowEqualityScalarFunction extends ScalarFunction
            implements SpecializedFunction {

        private static final DataType IN_ROW_TYPE =
                DataTypes.ROW(
                        DataTypes.FIELD("nested0", DataTypes.ARRAY(DataTypes.INT())),
                        DataTypes.FIELD("nested1", DataTypes.DECIMAL(6, 3)));

        private static final DataType OUT_ROW_TYPE =
                DataTypes.ROW(
                        DataTypes.FIELD("result0", DataTypes.ARRAY(DataTypes.BIGINT())),
                        DataTypes.FIELD("result1", DataTypes.DOUBLE()));

        private final ExpressionEvaluator rowEqualizer;
        private final ExpressionEvaluator rowCaster;
        private transient MethodHandle rowEqualizerHandle;
        private transient MethodHandle rowCasterHandle;

        public RowEqualityScalarFunction(
                ExpressionEvaluator rowEqualizer, ExpressionEvaluator rowCaster) {
            this.rowEqualizer = rowEqualizer;
            this.rowCaster = rowCaster;
        }

        public RowEqualityScalarFunction() {
            this(null, null); // filled during specialization
        }

        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .typedArguments(IN_ROW_TYPE, IN_ROW_TYPE)
                    .outputTypeStrategy(call -> Optional.of(OUT_ROW_TYPE))
                    .build();
        }

        @Override
        public RowEqualityScalarFunction specialize(SpecializedContext context) {
            final ExpressionEvaluator rowEqualizer =
                    context.createEvaluator(
                            $("a").isEqual($("b")).ifNull($("on_null")),
                            DataTypes.BOOLEAN().notNull().bridgedTo(boolean.class),
                            DataTypes.FIELD("a", IN_ROW_TYPE),
                            DataTypes.FIELD("b", IN_ROW_TYPE),
                            DataTypes.FIELD(
                                    "on_null",
                                    DataTypes.BOOLEAN().notNull().bridgedTo(boolean.class)));
            final ExpressionEvaluator rowCaster =
                    context.createEvaluator(
                            BuiltInFunctionDefinitions.CAST, OUT_ROW_TYPE, IN_ROW_TYPE);
            return new RowEqualityScalarFunction(rowEqualizer, rowCaster);
        }

        @Override
        public void open(FunctionContext context) throws Exception {
            Preconditions.checkNotNull(rowEqualizer);
            Preconditions.checkNotNull(rowCaster);
            rowEqualizerHandle = rowEqualizer.open(context);
            rowCasterHandle = rowCaster.open(context);
        }

        public Row eval(Row a, Row b) {
            try {
                final boolean isEqual = (boolean) rowEqualizerHandle.invokeExact(a, b, true);
                if (isEqual) {
                    return (Row) rowCasterHandle.invokeExact(a);
                }
                return null;
            } catch (Throwable t) {
                throw new FlinkRuntimeException(t);
            }
        }
    }

    /** A function that takes BOOLEAN NOT NULL. */
    public static class BoolEcho extends ScalarFunction {
        public Boolean eval(@DataTypeHint("BOOLEAN NOT NULL") Boolean b) {
            return b;
        }
    }

    /** A function that contains a local variable with multi blocks. */
    public static class MultiLocalVariableBlocksClass extends ScalarFunction {

        public Long eval(Long a, Long b) {
            long localVariable;
            if (a == null) {
                // block 1
                localVariable = 0;
            } else if (a == 0) {
                // block 2
                localVariable = -1;
            } else if (b < 1) {
                // block 3
                localVariable = -1L * a;
            } else {
                // block 4
                localVariable = a;
            }

            return localVariable * Optional.ofNullable(b).orElse(0L);
        }
    }

    private interface FunctionCreator {
        void createFunction(TableEnvironment environment);
    }

    private static String getTableFunctionAsTable(
            final String functionName, final String input, final boolean withTableWrapper) {
        if (withTableWrapper) {
            return "TABLE(" + functionName + "(" + input + "))";
        }
        return functionName + "(" + input + ")";
    }
}
