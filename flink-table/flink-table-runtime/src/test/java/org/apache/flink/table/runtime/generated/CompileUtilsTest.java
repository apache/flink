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

package org.apache.flink.table.runtime.generated;

import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.FlinkUserCodeClassLoader;
import org.apache.flink.util.FlinkUserCodeClassLoaders;
import org.apache.flink.util.MutableURLClassLoader;

import org.apache.flink.shaded.guava33.com.google.common.base.Ticker;
import org.apache.flink.shaded.guava33.com.google.common.cache.Cache;
import org.apache.flink.shaded.guava33.com.google.common.cache.CacheBuilder;

import org.codehaus.janino.ExpressionEvaluator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CompileUtils}. */
class CompileUtilsTest {

    @BeforeEach
    void before() {
        // cleanup cached class before tests
        CompileUtils.COMPILED_CLASS_CACHE.invalidateAll();
        CompileUtils.COMPILED_EXPRESSION_CACHE.invalidateAll();
    }

    @Test
    void testCacheReuse() {
        String code = "public class Main {\n" + "  int i;\n" + "  int j;\n" + "}";

        Class<?> class1 = CompileUtils.compile(this.getClass().getClassLoader(), "Main", code);
        Class<?> class2 = CompileUtils.compile(this.getClass().getClassLoader(), "Main", code);
        Class<?> class3 = CompileUtils.compile(new TestClassLoader(), "Main", code);
        assertThat(class2).isSameAs(class1);
        assertThat(class3).isNotSameAs(class1);
    }

    @ParameterizedTest(name = "checkClassLoaderLeak = {0}")
    @ValueSource(booleans = {true, false})
    void testCacheDropsClassesOfClosedUserCodeClassLoader(boolean checkClassLoaderLeak)
            throws Exception {
        String code = "public class Main {\n" + "  int i;\n" + "  int j;\n" + "}";
        MutableURLClassLoader closedClassLoader =
                newUserCodeClassLoader(new URL[0], checkClassLoaderLeak);
        MutableURLClassLoader openClassLoader =
                newUserCodeClassLoader(new URL[0], checkClassLoaderLeak);

        CompileUtils.compile(closedClassLoader, "Main", code);
        Class<?> openClass = CompileUtils.compile(openClassLoader, "Main", code);
        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isEqualTo(2);

        closedClassLoader.close();

        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isOne();
        assertThat(CompileUtils.compile(openClassLoader, "Main", code)).isSameAs(openClass);
        openClassLoader.close();
        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isZero();
    }

    @Test
    void testCacheDropsClassesCompiledAfterTheClassLoaderClosed() throws Exception {
        String code = "public class Main {\n" + "  int i;\n" + "  int j;\n" + "}";
        MutableURLClassLoader classLoader = newUserCodeClassLoader(new URL[0], false);
        classLoader.close();

        CompileUtils.compile(classLoader, "Main", code);

        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isZero();
    }

    @Test
    void testCacheDropsClassesOfSafetyNetAndTheClassLoaderItWraps() throws Exception {
        String code = "public class Main {\n" + "  int i;\n" + "  int j;\n" + "}";
        URL testClasses = getClass().getProtectionDomain().getCodeSource().getLocation();
        MutableURLClassLoader safetyNet = newUserCodeClassLoader(new URL[] {testClasses}, true);
        ClassLoader wrapped = safetyNet.loadClass(getClass().getName()).getClassLoader();
        assertThat(wrapped).isNotSameAs(safetyNet).isInstanceOf(FlinkUserCodeClassLoader.class);

        CompileUtils.compile(safetyNet, "Main", code);
        CompileUtils.compile(wrapped, "Main", code);
        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isEqualTo(2);

        safetyNet.close();

        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isZero();
    }

    @ParameterizedTest(name = "checkClassLoaderLeak = {0}")
    @ValueSource(booleans = {true, false})
    void testCacheDropsClassesCompiledByGeneratedCode(boolean checkClassLoaderLeak)
            throws Exception {
        MutableURLClassLoader classLoader =
                newUserCodeClassLoader(new URL[0], checkClassLoaderLeak);
        Class<?> generated = CompileUtils.compile(classLoader, "Main", "public class Main {}");
        CompileUtils.compile(generated.getClassLoader(), "Converter", "public class Converter {}");
        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isEqualTo(2);

        classLoader.close();

        assertThat(CompileUtils.COMPILED_CLASS_CACHE.size()).isZero();
    }

    @Test
    void testRemoveClassesEvictsExpiredClasses() {
        AtomicLong nanos = new AtomicLong();
        Cache<CompileUtils.ClassKey, Class<?>> cache =
                CacheBuilder.newBuilder()
                        .expireAfterAccess(Duration.ofMinutes(5))
                        .ticker(
                                new Ticker() {
                                    @Override
                                    public long read() {
                                        return nanos.get();
                                    }
                                })
                        .build();
        cache.put(new CompileUtils.ClassKey(1, 1, "code"), getClass());
        nanos.addAndGet(Duration.ofMinutes(6).toNanos());

        CompileUtils.removeClasses(cache, 1);

        assertThat(cache.size()).isZero();
    }

    private MutableURLClassLoader newUserCodeClassLoader(URL[] urls, boolean checkClassLoaderLeak) {
        return FlinkUserCodeClassLoaders.childFirst(
                urls,
                getClass().getClassLoader(),
                new String[0],
                FlinkUserCodeClassLoader.NOOP_EXCEPTION_HANDLER,
                checkClassLoaderLeak);
    }

    @Test
    void testExpressionCacheReuse() {
        String code = "a + b";

        ExpressionEvaluator evaluator1 =
                CompileUtils.compileExpression(
                        code,
                        Arrays.asList("a", "b"),
                        Arrays.asList(Integer.class, Integer.class),
                        Integer.class);
        ExpressionEvaluator evaluator2 =
                CompileUtils.compileExpression(
                        code,
                        Arrays.asList("a", "b"),
                        Arrays.asList(Integer.class, Integer.class),
                        Integer.class);
        ExpressionEvaluator evaluator3 =
                CompileUtils.compileExpression(
                        code,
                        Arrays.asList("a", "b"),
                        Arrays.asList(String.class, String.class),
                        String.class);
        assertThat(evaluator2).isSameAs(evaluator1);
        assertThat(evaluator3).isNotSameAs(evaluator1);
    }

    @Test
    void testWrongCode() {
        String code = "public class111 Main {\n" + "  int i;\n" + "  int j;\n" + "}";
        assertThatThrownBy(
                        () -> CompileUtils.compile(this.getClass().getClassLoader(), "Main", code))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(
                        "Table program cannot be compiled. This is a bug. Please file an issue.");
    }

    private static class TestClassLoader extends URLClassLoader {

        TestClassLoader() {
            super(new URL[0], Thread.currentThread().getContextClassLoader());
        }
    }
}
