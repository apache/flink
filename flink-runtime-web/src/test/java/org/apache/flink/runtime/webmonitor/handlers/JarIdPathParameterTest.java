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

package org.apache.flink.runtime.webmonitor.handlers;

import org.apache.flink.runtime.rest.messages.ConversionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link JarIdPathParameter}. */
class JarIdPathParameterTest {

    private JarIdPathParameter jarIdPathParameter = new JarIdPathParameter();

    @Test
    void testJarIdWithParentDir() throws Exception {
        assertThatThrownBy(() -> jarIdPathParameter.convertFromString("../../test.jar"))
                .isInstanceOf(ConversionException.class);
    }

    @ParameterizedTest(name = "jarId={0}")
    @MethodSource(
            "org.apache.flink.runtime.webmonitor.handlers.JarIdHandlerContract#jarIdsThatAreNotFileNames")
    void testJarIdThatIsNotAFileNameIsRejected(final String jarId) {
        assertThatThrownBy(() -> jarIdPathParameter.convertFromString(jarId))
                .isInstanceOf(ConversionException.class);
    }

    @ParameterizedTest(name = "jarId={0}")
    @ValueSource(strings = {"dir/test.jar", "/test.jar", "test.jar/", "a/.."})
    void testJarIdWithPathSeparator(final String jarId) {
        assertThatThrownBy(() -> jarIdPathParameter.convertFromString(jarId))
                .isInstanceOf(ConversionException.class);
    }

    @ParameterizedTest(name = "jarId={0}")
    @ValueSource(strings = {"test.jar", ".hidden", "...", "..test.log", "test..log"})
    void testConvertFromString(final String jarId) throws Exception {
        assertThat(jarIdPathParameter.convertFromString(jarId)).isEqualTo(jarId);
    }

    @Test
    void testConvertToString() throws Exception {
        final String expected = "test.jar";
        final String toString = jarIdPathParameter.convertToString(expected);
        assertThat(toString).isEqualTo(expected);
    }
}
