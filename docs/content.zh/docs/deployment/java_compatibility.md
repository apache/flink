---
title: Java Compatibility
weight: 2
type: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Java compatibility

This page lists which Java versions Flink supports and what limitations apply (if any).

Java 17 is the minimum. Support for Java 11 was added in Flink 1.10 and removed in Flink 2.5.

## Java 17

We use Java 17 by default in Flink 2.0.0 and is the recommended Java version to run Flink on.
This is the default version for docker images.

Support for Java Records was added in Flink 1.19 ([FLINK-32380](https://issues.apache.org/jira/browse/FLINK-32380)).
Java records are handled as [POJO types]({{< ref "docs/dev/datastream/fault-tolerance/serialization/types_serialization" >}}#pojos) and serialized via their canonical constructor.

### Untested Flink features

These Flink features have not been tested with Java 17:

* Hive connector
* Hbase 1.x connector

## Java 21

Experimental support for Java 21 was added in 2.0.0. ([FLINK-33163](https://issues.apache.org/jira/browse/FLINK-33163))

### Untested Flink features

These Flink features have not been tested with Java 21:

* Hive connector
* Hbase 1.x connector

## Java 25

Experimental support for Java 25 was added in Flink 2.5 ([FLINK-37719](https://issues.apache.org/jira/browse/FLINK-37719)).
Bugs that only occur on Java 25 do not block a release.

### Known limitations

* Java 25 does not allow setting a Security Manager ([JEP 486](https://openjdk.org/jeps/486)).
  JobManager and TaskManager processes fail to start if [cluster.intercept-user-system-exit]({{< ref "docs/deployment/config" >}}#cluster-intercept-user-system-exit)
  is not `DISABLED` or [cluster.processes.halt-on-fatal-error]({{< ref "docs/deployment/config" >}}#cluster-processes-halt-on-fatal-error) is `true`.
  See [FLINK-36902](https://issues.apache.org/jira/browse/FLINK-36902).
* Hadoop versions before 3.4.3 do not work on Java 25 ([HADOOP-19212](https://issues.apache.org/jira/browse/HADOOP-19212)).
  Setups that add such a version to the classpath themselves, for example to deploy on YARN or to access HDFS,
  fail with errors such as `UnsupportedOperationException: getSubject is not supported`.

## JDK modularization

Starting with Java 16 Java applications have to fully cooperate with the JDK modularization, also known as [Project Jigsaw](https://openjdk.org/projects/jigsaw/).
This means that access to JDK classes/internal must be explicitly allowed by the application when it is started, on a per-module basis, in the form of --add-opens/--add-exports JVM arguments.

Since Flink uses reflection for serializing user-defined functions and data (via Kryo), this means that if your UDFs or data types use JDK classes you may have to allow access to these JDK classes.

These should be configured via the [env.java.opts.all]({{< ref "docs/deployment/config" >}}#env-java-opts-all) option.

In the default configuration in the Flink distribution this option is configured such that Flink itself works on Java 17 or later.  
The list of configured arguments must not be shortened, but only extended.

## Known issues

* Mandatory Kryo dependency upgrade, [FLIP-371](https://cwiki.apache.org/confluence/display/FLINK/FLIP-317%3A+Upgrade+Kryo+from+2.24.0+to+5.5.0).
* SIGSEGV in C2 Compiler thread: Early Java 17 builds are affected by a bug where the JVM can fail abruptly. Update your Java 17 installation to resolve the issue. See [JDK-8277529](https://bugs.openjdk.org/browse/JDK-8277529) for details.
