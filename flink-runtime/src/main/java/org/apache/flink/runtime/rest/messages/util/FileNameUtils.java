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

package org.apache.flink.runtime.rest.messages.util;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;

/** Utilities for file names that REST path parameters resolve against a directory. */
public final class FileNameUtils {

    /**
     * Returns true if {@code name} is a valid, non-empty file name that doesn't contain path
     * separators and isn't {@code .} or {@code ..}.
     */
    public static boolean isPlainFileName(final String name) {
        if (name.isEmpty() || name.equals(".") || name.equals("..")) {
            return false;
        }
        final Path fileName;
        try {
            fileName = Paths.get(name).getFileName();
        } catch (final InvalidPathException e) {
            return false;
        }
        return fileName != null && fileName.toString().equals(name);
    }

    private FileNameUtils() {}
}
