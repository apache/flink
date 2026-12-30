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

package org.apache.flink.util;

import org.junit.jupiter.api.Test;

import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the {@link FlinkUserCodeClassLoader}. */
class FlinkUserCodeClassLoaderTest {
    @Test
    void testExceptionHandling() {
        RuntimeException expectedException = new RuntimeException("Expected exception");
        AtomicReference<Throwable> handledException = new AtomicReference<>();

        assertThatThrownBy(
                        () -> {
                            try (FlinkUserCodeClassLoader classLoaderWithErrorHandler =
                                    new ThrowingURLClassLoader(
                                            handledException::set, expectedException)) {
                                classLoaderWithErrorHandler.loadClass("dummy.class");
                            }
                        })
                .isSameAs(expectedException);

        assertThat(handledException.get()).isSameAs(expectedException);
    }

    @Test
    void testCloseHooksRunOnceOnClose() throws Exception {
        final List<String> calls = new ArrayList<>();
        final FlinkUserCodeClassLoader classLoader = newClassLoader();
        classLoader.registerCloseHookIfAbsent("a", () -> calls.add("a"));
        classLoader.registerCloseHookIfAbsent("b", () -> calls.add("b"));
        classLoader.registerCloseHookIfAbsent("a", () -> calls.add("a2"));
        assertThat(calls).isEmpty();

        classLoader.close();
        assertThat(calls).containsExactly("a", "b");

        classLoader.close();
        assertThat(calls).containsExactly("a", "b");
    }

    @Test
    void testCloseHookRegisteredAfterCloseRunsAtOnce() throws Exception {
        final List<String> calls = new ArrayList<>();
        final FlinkUserCodeClassLoader classLoader = newClassLoader();
        classLoader.close();

        classLoader.registerCloseHookIfAbsent("a", () -> calls.add("a"));
        assertThat(calls).containsExactly("a");
    }

    @Test
    void testFailingCloseHookDoesNotStopTheOthersOrTheClose() throws Exception {
        final List<String> calls = new ArrayList<>();
        final FlinkUserCodeClassLoader classLoader = newClassLoader();
        classLoader.registerCloseHookIfAbsent(
                "failing",
                () -> {
                    throw new RuntimeException("Expected exception");
                });
        classLoader.registerCloseHookIfAbsent("b", () -> calls.add("b"));

        classLoader.close();

        assertThat(calls).containsExactly("b");
        classLoader.registerCloseHookIfAbsent("c", () -> calls.add("c"));
        assertThat(calls).containsExactly("b", "c");
    }

    private static FlinkUserCodeClassLoader newClassLoader() {
        return new ThrowingURLClassLoader(
                FlinkUserCodeClassLoader.NOOP_EXCEPTION_HANDLER,
                new RuntimeException("Not expected to load classes"));
    }

    private static class ThrowingURLClassLoader extends FlinkUserCodeClassLoader {
        private final RuntimeException expectedException;

        ThrowingURLClassLoader(
                Consumer<Throwable> classLoadingExceptionHandler,
                RuntimeException expectedException) {
            super(new URL[] {}, null, classLoadingExceptionHandler);
            this.expectedException = expectedException;
        }

        @Override
        protected Class<?> loadClassWithoutExceptionHandling(String name, boolean resolve) {
            throw expectedException;
        }

        @Override
        public MutableURLClassLoader copy() {
            return new ThrowingURLClassLoader(classLoadingExceptionHandler, expectedException);
        }
    }
}
