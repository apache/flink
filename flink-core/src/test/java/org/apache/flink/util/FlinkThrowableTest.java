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

import org.apache.flink.api.common.errors.ErrorAttribute;
import org.apache.flink.api.common.errors.ErrorCategory;
import org.apache.flink.api.common.errors.FlinkError;
import org.apache.flink.api.common.errors.FlinkThrowable;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link FlinkThrowable} in {@link FlinkRuntimeException} and {@link FlinkException}. */
class FlinkThrowableTest {

    @Test
    void testExceptionOfError() {
        final IOException cause = new IOException("cause");
        final FlinkRuntimeException e =
                new FlinkRuntimeException(TestError.OBJECT_NOT_FOUND, cause, "t", "db");

        assertThat(e).hasMessage("Object 't' does not exist in 'db'.").hasCause(cause);
        assertThat(e.getError()).contains(TestError.OBJECT_NOT_FOUND);
        assertThat(e.getErrorArgs())
                .containsExactly(entry("objectName", "t"), entry("location", "db"));
        assertThat(e.<String>getErrorArg("location")).isEqualTo("db");
        assertThat(e.getRedactedMessage()).isEqualTo("Object <redacted> does not exist in 'db'.");
        assertThat(e.is(TestError.OBJECT_NOT_FOUND)).isTrue();
        assertThat(e.is(TestError.OBJECT_ALREADY_EXISTS)).isFalse();
    }

    @Test
    void testExceptionWithFreeTextMessage() {
        final FlinkException e = new FlinkException("Object t does not exist.");

        assertThat(e.getError()).isEmpty();
        assertThat(e.getErrorArgs()).isEmpty();
        assertThat(e.getRedactedMessage()).isEqualTo("<redacted>");
        assertThat(e.is(TestError.OBJECT_NOT_FOUND)).isFalse();
        assertThatThrownBy(() -> e.getErrorArg("objectName"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The throwable has no argument for parameter 'objectName'.");
    }

    @Test
    void testInvalidArgumentsKeepTheCause() {
        final IOException cause = new IOException("cause");

        assertThatThrownBy(() -> new FlinkException(TestError.OBJECT_NOT_FOUND, cause, "t"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Error 'OBJECT_NOT_FOUND' expects 2 arguments, but got 1.")
                .hasCause(cause);
    }

    @Test
    void testNullArguments() {
        final FlinkException e =
                new FlinkException(TestError.OBJECT_NOT_FOUND, (String) null, "db");

        assertThat(e).hasMessage("Object 'null' does not exist in 'db'.").hasNoCause();
        assertThat(e.<String>getErrorArg("objectName")).isNull();
        assertThat(e.getErrorArgs())
                .containsExactly(entry("objectName", null), entry("location", "db"));

        // Java passes a single literal null as a null array.
        final FlinkRuntimeException single =
                new FlinkRuntimeException(TestError.OBJECT_ALREADY_EXISTS, (Object[]) null);
        assertThat(single).hasMessage("Object 'null' already exists.");
        assertThat(single.<String>getErrorArg("objectName")).isNull();
    }

    @Test
    void testNullErrorKeepsTheCause() {
        final IOException cause = new IOException("cause");

        assertThatThrownBy(() -> new FlinkException((FlinkError) null, cause))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Error must not be null.")
                .hasCause(cause);
    }

    @Test
    void testErrorThatIsNoEnumConstant() {
        final IOException cause = new IOException("cause");
        final FlinkError error = new NonEnumError();

        assertThatThrownBy(() -> new FlinkException(error, cause))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Error 'NON_ENUM' must be an enum constant, but is a "
                                + NonEnumError.class.getName()
                                + ".")
                .hasCause(cause);
    }

    @Test
    void testRedactedMessageIfArgumentsDoNotMatchTheError() {
        // As if serialized by a version with other parameters.
        final Map<String, Object> otherOrder = new LinkedHashMap<>();
        otherOrder.put("location", "db");
        otherOrder.put("objectName", "t");
        final Map<String, Object> otherType = new LinkedHashMap<>();
        otherType.put("objectName", 1);
        otherType.put("location", "db");

        for (Map<String, Object> arguments : List.of(otherOrder, otherType)) {
            final FlinkThrowable e =
                    new FlinkException(TestError.OBJECT_NOT_FOUND, "t", "db") {
                        @Override
                        public Map<String, Object> getErrorArgs() {
                            return arguments;
                        }
                    };
            assertThat(e.getRedactedMessage()).isEqualTo("OBJECT_NOT_FOUND: <redacted>");
        }
    }

    @Test
    void testFindCause() throws FlinkException {
        final FlinkException error = new FlinkException(TestError.OBJECT_ALREADY_EXISTS, "t");
        final RuntimeException wrapper = new RuntimeException("wrapper", error);

        assertThat(FlinkThrowable.get(error)).containsSame(error);
        assertThat(FlinkThrowable.get(wrapper)).isEmpty();
        assertThat(FlinkThrowable.get(error, TestError.OBJECT_ALREADY_EXISTS)).containsSame(error);
        assertThat(FlinkThrowable.get(error, TestError.OBJECT_NOT_FOUND)).isEmpty();
        assertThat(FlinkThrowable.getOrThrow(error, TestError.OBJECT_ALREADY_EXISTS))
                .isSameAs(error);
        assertThatThrownBy(
                        () -> FlinkThrowable.getOrThrow(wrapper, TestError.OBJECT_ALREADY_EXISTS))
                .isSameAs(wrapper);

        assertThat(FlinkThrowable.findCause(wrapper, TestError.OBJECT_ALREADY_EXISTS))
                .containsSame(error);
        assertThat(FlinkThrowable.findCause(wrapper, TestError.OBJECT_NOT_FOUND)).isEmpty();
        assertThat(FlinkThrowable.findCauseOrThrow(wrapper, TestError.OBJECT_ALREADY_EXISTS))
                .isSameAs(error);
        assertThatThrownBy(
                        () -> FlinkThrowable.findCauseOrThrow(wrapper, TestError.OBJECT_NOT_FOUND))
                .isSameAs(wrapper);

        final FlinkRuntimeException outer =
                new FlinkRuntimeException("Could not create t.", wrapper);
        assertThat(outer.findCause(TestError.OBJECT_ALREADY_EXISTS)).containsSame(error);
        assertThat(outer.containsCause(TestError.OBJECT_NOT_FOUND)).isFalse();
    }

    @Test
    void testSerialization() throws Exception {
        final FlinkRuntimeException e =
                new FlinkRuntimeException(TestError.OBJECT_NOT_FOUND, "t", "db");

        final FlinkRuntimeException copy = InstantiationUtil.clone(e);

        assertThat(copy).hasMessage("Object 't' does not exist in 'db'.");
        assertThat(copy.is(TestError.OBJECT_NOT_FOUND)).isTrue();
        assertThat(copy.getErrorArgs())
                .containsExactly(entry("objectName", "t"), entry("location", "db"));
    }

    private static class NonEnumError implements FlinkError {
        @Override
        public String name() {
            return "NON_ENUM";
        }

        @Override
        public ErrorCategory getCategory() {
            return ErrorCategory.USER;
        }

        @Override
        public Map<ErrorAttribute, Object> getAttributes() {
            return Map.of();
        }

        @Override
        public String getMessageTemplate() {
            return "Not an enum constant.";
        }

        @Override
        public List<Parameter> getParameters() {
            return List.of();
        }
    }

    private enum TestError implements FlinkError {
        OBJECT_NOT_FOUND(
                "Object {objectName} does not exist in {location}.",
                Parameter.sensitive("objectName", String.class),
                Parameter.of("location", String.class)),

        OBJECT_ALREADY_EXISTS(
                "Object {objectName} already exists.",
                Parameter.sensitive("objectName", String.class));

        private final String messageTemplate;
        private final List<Parameter> parameters;

        TestError(String messageTemplate, Parameter... parameters) {
            this.messageTemplate = messageTemplate;
            this.parameters = List.of(parameters);
        }

        @Override
        public ErrorCategory getCategory() {
            return ErrorCategory.USER;
        }

        @Override
        public Map<ErrorAttribute, Object> getAttributes() {
            return Map.of();
        }

        @Override
        public String getMessageTemplate() {
            return messageTemplate;
        }

        @Override
        public List<Parameter> getParameters() {
            return parameters;
        }
    }
}
