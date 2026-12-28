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

package org.apache.flink.table.utils;

import org.apache.flink.annotation.Internal;

import org.w3c.dom.DOMException;
import org.w3c.dom.Document;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;

/** Checks the names of XML elements and attributes for {@code XML_STRING}. */
@Internal
public final class XmlNames {

    // The DOM document that names are checked with. It isn't thread-safe, so each thread has its
    // own.
    private static final ThreadLocal<Document> NAME_DOCUMENT =
            ThreadLocal.withInitial(XmlNames::newDocument);

    private XmlNames() {}

    /**
     * Whether {@code PARSE_XML} accepts the name, without checking its namespace prefix. The DOM of
     * the JDK accepts the same names as the XML parser of the JDK that {@code PARSE_XML} uses.
     */
    public static boolean isName(String name) {
        try {
            NAME_DOCUMENT.get().createElement(name);
            return true;
        } catch (DOMException e) {
            return false;
        }
    }

    private static Document newDocument() {
        try {
            return DocumentBuilderFactory.newDefaultInstance().newDocumentBuilder().newDocument();
        } catch (ParserConfigurationException e) {
            throw new IllegalStateException(e);
        }
    }
}
