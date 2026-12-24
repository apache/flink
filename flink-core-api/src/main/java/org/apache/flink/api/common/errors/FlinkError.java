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

package org.apache.flink.api.common.errors;

import org.apache.flink.annotation.PublicEvolving;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * A kind of error, such as "table not found", with a stable name, a category, attributes and a
 * message template with typed parameters.
 *
 * <p>With it, code can react to a certain error, find it among the causes of an exception, or show
 * a different message, all without parsing text.
 *
 * <p>Each component declares its errors in an enum. A {@link FlinkThrowable} is an exception that
 * can carry one of them together with its arguments, such as {@code FlinkException} and {@code
 * FlinkRuntimeException}. A subclass needs their two constructors that take an error.
 *
 * <h2>Declaring an error</h2>
 *
 * <p>Add a constant to the enum of the component, such as {@code TableError} for the Table API and
 * SQL:
 *
 * <pre>{@code
 * // The name is unique across Flink.
 * TABLE_NOT_FOUND(
 *         // The category: who has to act on the error.
 *         ErrorCategory.USER,
 *         // An attribute: the SQLSTATE.
 *         "42P01",
 *         // The message template: a short error, the details and a hint.
 *         "Invalid table. "
 *                 + "Table {objectName} does not exist. "
 *                 + "Check the name and the current catalog and database.",
 *         // A typed parameter. Sensitive arguments are left out of redacted messages.
 *         Parameter.sensitive("objectName", ObjectIdentifier.class))
 * }</pre>
 *
 * <p>The name, category, attributes and parameters are part of the API. The message template can
 * change between versions.
 *
 * <p>For a new enum, use {@code TableError} as the template. Without a SQLSTATE, return an empty
 * map from {@link #getAttributes()} and don't override {@link #format(List)} and {@link
 * #formatRedacted(List, String)}. Test the enum with {@code FlinkErrorTestUtils} from the test-jar
 * of {@code flink-core}, as {@code TableErrorTest} does. Implementations must be enums, because
 * errors are compared by identity.
 *
 * <h2>Throwing an error</h2>
 *
 * <p>Pass one argument per parameter, after the cause if there is one. The number and types of the
 * arguments are only checked at runtime, so cover the call with a test.
 *
 * <pre>{@code
 * throw new ValidationException(TableError.TABLE_NOT_FOUND, objectIdentifier);
 * throw new ValidationException(TableError.TABLE_NOT_FOUND, cause, objectIdentifier);
 *
 * // Invalid table. Table `c`.`db`.`t` does not exist. Check the name and the current catalog and
 * // database. SQLSTATE: 42P01
 * }</pre>
 *
 * <h2>Handling an error</h2>
 *
 * <p>Compare the error instead of parsing the message. {@link FlinkThrowable} has methods to search
 * the causes, to read the arguments and to get a redacted message for logs:
 *
 * <pre>{@code
 * Optional<FlinkThrowable> notFound = FlinkThrowable.findCause(e, TableError.TABLE_NOT_FOUND);
 * if (notFound.isPresent()) {
 *     ObjectIdentifier table = notFound.get().getErrorArg("objectName");
 *     LOG.info("Table is missing: {}", notFound.get().getRedactedMessage());
 * }
 * }</pre>
 */
@PublicEvolving
public interface FlinkError extends Serializable {

    /** The name of the error, unique across Flink, such as {@code TABLE_NOT_FOUND}. */
    String name();

    /** Who has to act on the error. */
    ErrorCategory getCategory();

    /** Additional metadata, with a value of {@link ErrorAttribute#getType()} per attribute. */
    Map<ErrorAttribute, Object> getAttributes();

    /**
     * The message with a {@code {name}} placeholder per parameter.
     *
     * <p>A good message template usually has three parts:
     *
     * <ol>
     *   <li>A short error: {@code "Invalid table."}
     *   <li>More details, with the parameters: {@code "Table {objectName} does not exist."}
     *   <li>A helpful hint, what the reader can do about it: {@code "Check the name and the current
     *       catalog and database."}
     * </ol>
     *
     * <p>Don't put quotes around placeholders. {@link #format(List)} adds them where they are
     * needed.
     */
    String getMessageTemplate();

    /** The parameters of the message template, in the order the arguments are passed. */
    List<Parameter> getParameters();

    /**
     * Checks that the arguments match the parameters in number and type. Null is a valid argument
     * for every parameter.
     *
     * @throws IllegalArgumentException if the arguments don't match the parameters
     */
    default void validateArguments(List<Object> arguments) {
        final List<Parameter> parameters = getParameters();
        if (arguments.size() != parameters.size()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Error '%s' expects %d arguments, but got %d.",
                            name(), parameters.size(), arguments.size()));
        }
        for (int i = 0; i < parameters.size(); i++) {
            final Parameter parameter = parameters.get(i);
            final Object argument = arguments.get(i);
            if (argument != null && !parameter.getType().isInstance(argument)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Error '%s' expects an argument of type %s for parameter '%s', but got %s.",
                                name(),
                                parameter.getType().getTypeName(),
                                parameter.getName(),
                                argument.getClass().getTypeName()));
            }
        }
    }

    /**
     * Returns the message template with each placeholder replaced by its argument. This is the
     * detail message of exceptions created from this error.
     *
     * <p>Arguments of {@link String} parameters are put in single quotes. All others are printed
     * with {@link Object#toString()}, which can add its own quotes, as in {@code ObjectIdentifier}.
     *
     * <p>Errors can override this method to customize the message. Callers have to check the
     * arguments with {@link #validateArguments(List)} first.
     */
    default String format(List<Object> arguments) {
        return fillTemplate(arguments, null);
    }

    /**
     * Returns the message like {@link #format(List)}, but with the arguments of {@link
     * Parameter#isSensitive() sensitive} parameters replaced by the given text. Meant for logs.
     *
     * <p>Errors that override {@link #format(List)} have to override this method too. Callers have
     * to check the arguments with {@link #validateArguments(List)} first.
     */
    default String formatRedacted(List<Object> arguments, String replacement) {
        Objects.requireNonNull(replacement, "Replacement must not be null.");
        return fillTemplate(arguments, replacement);
    }

    /**
     * Fills the template in a single pass, so that a placeholder inside an argument stays as it is.
     * A brace that doesn't start a placeholder of a parameter stays as it is too.
     */
    private String fillTemplate(List<Object> arguments, @Nullable String replacement) {
        final List<Parameter> parameters = getParameters();
        final String template = getMessageTemplate();
        final StringBuilder message = new StringBuilder(template.length());
        int position = 0;
        while (true) {
            final int open = template.indexOf('{', position);
            final int close = open < 0 ? -1 : template.indexOf('}', open);
            if (close < 0) {
                break;
            }
            final int index = indexOfParameter(parameters, template.substring(open + 1, close));
            if (index < 0) {
                message.append(template, position, open + 1);
                position = open + 1;
                continue;
            }
            final Parameter parameter = parameters.get(index);
            message.append(template, position, open);
            message.append(
                    replacement != null && parameter.isSensitive()
                            ? replacement
                            : formatArgument(parameter, arguments.get(index)));
            position = close + 1;
        }
        return message.append(template, position, template.length()).toString();
    }

    private static String formatArgument(Parameter parameter, @Nullable Object argument) {
        return parameter.getType() == String.class
                ? "'" + argument + "'"
                : String.valueOf(argument);
    }

    private static int indexOfParameter(List<Parameter> parameters, String name) {
        for (int i = 0; i < parameters.size(); i++) {
            if (parameters.get(i).getName().equals(name)) {
                return i;
            }
        }
        return -1;
    }

    /** A named and typed parameter of a message template. */
    @PublicEvolving
    final class Parameter {

        private static final Pattern NAME = Pattern.compile("[a-zA-Z][a-zA-Z0-9]*");

        private final String name;
        private final Class<?> type;
        private final boolean sensitive;

        private Parameter(String name, Class<?> type, boolean sensitive) {
            Objects.requireNonNull(name, "Parameter name must not be null.");
            Objects.requireNonNull(type, "Parameter type must not be null.");
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException(
                        String.format(
                                "Parameter name '%s' must consist of letters and digits, "
                                        + "starting with a letter.",
                                name));
            }
            if (type.isPrimitive()) {
                throw new IllegalArgumentException(
                        String.format(
                                "Parameter '%s' must have the wrapper type of %s, such as Integer for int.",
                                name, type.getTypeName()));
            }
            if (!Serializable.class.isAssignableFrom(type)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Parameter '%s' must have a serializable type, but has %s.",
                                name, type.getTypeName()));
            }
            // The constructors of exceptions take the cause and the arguments as varargs, so a
            // single array or exception argument would bind to those instead of the parameter.
            if (type.isArray() || Throwable.class.isAssignableFrom(type)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Parameter '%s' must not have an array or exception type, but has %s.",
                                name, type.getTypeName()));
            }
            this.name = name;
            this.type = type;
            this.sensitive = sensitive;
        }

        /**
         * A parameter whose arguments never contain user data.
         *
         * @param name The name in the {@code {name}} placeholder
         * @param type The type of the arguments, which must be {@link Serializable} and not an
         *     array or an exception. Use the wrapper type for primitives, such as {@code
         *     Integer.class}. Interfaces such as {@link List} aren't serializable. Pass a joined
         *     {@code String} instead.
         */
        public static Parameter of(String name, Class<?> type) {
            return new Parameter(name, type, false);
        }

        /**
         * A parameter whose arguments can contain user data, such as identifiers or literals from a
         * SQL statement, file paths, or payload from a serializer. {@link
         * FlinkError#formatRedacted(List, String)} replaces them.
         *
         * @param name The name in the {@code {name}} placeholder
         * @param type The type of the arguments, which must be {@link Serializable} and not an
         *     array or an exception. Use the wrapper type for primitives, such as {@code
         *     Integer.class}. Interfaces such as {@link List} aren't serializable. Pass a joined
         *     {@code String} instead.
         */
        public static Parameter sensitive(String name, Class<?> type) {
            return new Parameter(name, type, true);
        }

        public String getName() {
            return name;
        }

        public Class<?> getType() {
            return type;
        }

        public boolean isSensitive() {
            return sensitive;
        }
    }
}
