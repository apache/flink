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

package org.apache.flink.runtime.rest.messages;

import org.apache.flink.runtime.rest.handler.cluster.JobManagerCustomLogHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerCustomLogHandler;
import org.apache.flink.runtime.rest.messages.util.FileNameUtils;

import java.io.File;

/**
 * Parameters used by {@link TaskManagerCustomLogHandler} and {@link JobManagerCustomLogHandler}.
 */
public class LogFileNamePathParameter extends MessagePathParameter<String> {

    public static final String KEY = "filename";

    public LogFileNamePathParameter() {
        super(KEY);
    }

    @Override
    protected String convertFromString(String value) throws ConversionException {
        if (!FileNameUtils.isPlainFileName(new File(value).getName())) {
            throw new ConversionException(String.format("%s must name a file (%s)", KEY, value));
        }
        return value;
    }

    @Override
    protected String convertToString(String value) {
        return value;
    }

    @Override
    public String getDescription() {
        return "String value that identifies the file name from which to read.";
    }
}
