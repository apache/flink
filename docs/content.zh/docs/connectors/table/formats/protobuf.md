---
title: Protobuf
weight: 4
type: docs
aliases:
  - /zh/dev/table/connectors/formats/protobuf.html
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

# Protobuf 格式

{{< label "Format: Serialization Schema" >}}
{{< label "Format: Deserialization Schema" >}}

Protocol Buffers [Protobuf](https://developers.google.com/protocol-buffers) 格式支持基于 Protobuf 生成的类读写 Protobuf 数据。

依赖
------------

{{< sql_download_table "protobuf" >}}

如何创建一张基于 Protobuf 格式的表
----------------

下面是一个使用 Kafka 连接器和 Protobuf 格式创建表的示例。

以下是 proto 定义文件。

```
syntax = "proto2";
package com.example;
option java_package = "com.example";
option java_multiple_files = true;

message SimpleTest {
    optional int64 uid = 1;
    optional string name = 2;
    optional int32 category_type = 3;
    optional bytes content = 4;
    optional double price = 5;
    map<int64, InnerMessageTest> value_map = 6;
    repeated  InnerMessageTest value_arr = 7;
    optional Corpus corpus_int = 8; 
    optional Corpus corpus_str = 9; 
    
    message InnerMessageTest{
          optional int64 v1 =1;
          optional int32 v2 =2;
    }
    
    enum Corpus {
        UNIVERSAL = 0;
        WEB = 1;
        IMAGES = 2;
        LOCAL = 3;
        NEWS = 4;
        PRODUCTS = 5;
        VIDEO = 7;
      }
}
```

1. 使用 [`protoc`](https://developers.google.com/protocol-buffers/docs/javatutorial#compiling-your-protocol-buffers) 命令将 `.proto` 文件编译为 Java 类
2. 然后编译并打包这些类（无需将 proto-java 打包到 jar 中）
3. 最后，需要在 classpath 中提供该 `jar`，例如在 <a href="{{< ref "docs/sql/interfaces/sql-client" >}}">sql-client</a> 中通过 `-j` 传入

```sql
CREATE TABLE simple_test (
  uid BIGINT,
  name STRING,
  category_type INT,
  content BINARY,
  price DOUBLE,
  value_map map<BIGINT, row<v1 BIGINT, v2 INT>>,
  value_arr array<row<v1 BIGINT, v2 INT>>,
  corpus_int INT,
  corpus_str STRING
) WITH (
 'connector' = 'kafka',
 'topic' = 'user_behavior',
 'properties.bootstrap.servers' = 'localhost:9092',
 'properties.group.id' = 'testGroup',
 'format' = 'protobuf',
 'protobuf.message-class-name' = 'com.example.SimpleTest',
 'protobuf.ignore-parse-errors' = 'true'
)
```

Format 参数
----------------

<table class="table table-bordered">
    <thead>
      <tr>
        <th class="text-left" style="width: 25%">参数</th>
        <th class="text-center" style="width: 8%">是否必选</th>
        <th class="text-center" style="width: 8%">是否可转发</th>
        <th class="text-center" style="width: 7%">默认值</th>
        <th class="text-center" style="width: 10%">类型</th>
        <th class="text-center" style="width: 42%">描述</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td><h5>format</h5></td>
      <td>必选</td>
      <td>否</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>指定要使用的格式，这里应为 <code>'protobuf'</code>。</td>
    </tr>
    <tr>
      <td><h5>protobuf.message-class-name</h5></td>
      <td>必选</td>
      <td>否</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Protobuf 生成类的全限定名。该名称必须与 proto 定义文件中的 message 名称一致。内部类名称支持使用 <code>$</code>，例如 'com.example.OuterClass$MessageClass'</td>
    </tr>
    <tr>
      <td><h5>protobuf.ignore-parse-errors</h5></td>
      <td>可选</td>
      <td>否</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>可选配置，用于在解析出错时跳过对应行，而不是让作业失败。</td>
    </tr>
    <tr>
      <td><h5>protobuf.read-default-values</h5></td>
      <td>可选</td>
      <td>是</td>
      <td style="word-wrap: break-word;">false</td>
      <td>Boolean</td>
      <td>
          当该值设为 true 时，如果值为空，会读取 proto 文件中定义的默认值；当该值设为 false 时，如果二进制 protobuf 消息中不存在对应数据元素，则会生成 null 值。
          Flink 当前使用的 protobuf 版本（4.33.6）已正确支持 proto3 的字段存在性（field presence），因此非基本类型也支持 null 处理。
          请注意，将该值设为 true 会明显降低反序列化性能，具体取决于 schema 的复杂度和消息大小。
      </td>
    </tr>
    <tr>
      <td><h5>protobuf.write-null-string-literal</h5></td>
      <td>可选</td>
      <td>否</td>
      <td style="word-wrap: break-word;">""</td>
      <td>String</td>
      <td>
          在序列化为 protobuf 数据时，可通过该可选配置指定 Protobuf 数组或 map 中出现 null 值时使用的字符串常量。
      </td>
    </tr>
    </tbody>
</table>

数据类型映射
----------------

下表列出了 Flink 类型到 Protobuf 类型的映射关系。

<table class="table table-bordered">
    <thead>
      <tr>
        <th class="text-left">Flink SQL 类型</th>
        <th class="text-left">Protobuf 类型</th>
        <th class="text-left">描述</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td><code>CHAR / VARCHAR / STRING</code></td>
      <td><code>string</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>BOOLEAN</code></td>
      <td><code>bool</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>BINARY / VARBINARY</code></td>
      <td><code>bytes</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>INT</code></td>
      <td><code>int32</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>BIGINT</code></td>
      <td><code>int64</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>FLOAT</code></td>
      <td><code>float</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>DOUBLE</code></td>
      <td><code>double</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>ARRAY</code></td>
      <td><code>repeated</code></td>
      <td>元素不能为 null，字符串默认值可通过 <code>write-null-string-literal</code> 指定</td>
    </tr>
    <tr>
      <td><code>MAP</code></td>
      <td><code>map</code></td>
      <td>key 或 value 不能为 null，字符串默认值可通过 <code>write-null-string-literal</code> 指定</td>
    </tr>
    <tr>
      <td><code>ROW</code></td>
      <td><code>message</code></td>
      <td></td>
    </tr>
    <tr>
      <td><code>VARCHAR / CHAR / TINYINT / SMALLINT / INTEGER / BIGINT</code></td>
      <td><code>enum</code></td>
      <td>Protobuf 的 enum 值可以相应地映射为 Flink Row 的字符串或数字。</td>
    </tr>
    <tr>
      <td><code>ROW&lt;seconds BIGINT, nanos INT&gt;</code></td>
      <td><code>google.protobuf.timestamp</code></td>
      <td>google.protobuf.timestamp 类型可以结合 Row 类型和 protobuf 定义，映射为 UTC 纪元时间下的秒数和秒的小数部分（精度为纳秒）。</td>
    </tr>
    </tbody>
</table>

空值
----------------
由于 Protobuf 的 map 和数组不允许出现 null 值，因此从 Flink Row 转换为 Protobuf 时需要自动生成默认值。

<table class="table table-bordered">
    <thead>
      <tr>
        <th class="text-left">Protobuf 数据类型</th>
        <th class="text-left">默认值</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>int32 / int64 / float / double</td>
      <td>0</td>
    </tr>
    <tr>
      <td>string</td>
      <td>""</td>
    </tr>
    <tr>
      <td>bool</td>
      <td>false</td>
    </tr>
    <tr>
      <td>enum</td>
      <td>enum 的第一个元素</td>
    </tr>
    <tr>
      <td>binary</td>
      <td>ByteString.EMPTY</td>
    </tr>
    <tr>
      <td>message</td>
      <td>MESSAGE.getDefaultInstance()</td>
    </tr>
    </tbody>
</table>

OneOf 字段
----------------
在序列化过程中，无法保证同一个 one-of 组内的 Flink 字段最多只包含一个有效值。
序列化时，每个字段会按照 Flink schema 的顺序设置，因此同一个 one-of 组中位置靠后的字段会覆盖位置靠前的字段。

支持的 Protobuf 版本
------------

Flink 使用 protobuf-java 4.33.6（对应 Protocol Buffers 版本 33），支持以下特性：

- **Proto2 和 Proto3 语法**：传统的 `syntax = "proto2"` 和 `syntax = "proto3"` 定义
- **Protobuf Editions**：Protocol Buffers v27+ 引入的 `edition = "2023"` 和 `edition = "2024"` 新语法
- **改进的 proto3 字段存在性（field presence）检测**：更好地处理可选字段，不受旧版 protobuf 版本限制

### 使用 Protobuf Editions

Protobuf Editions 提供了融合 proto2 与 proto3 功能的统一语法。如果你的 `.proto` 文件中使用了 Editions，Flink 完全支持它们：

```
edition = "2023";
package com.example;
option java_package = "com.example";
option java_multiple_files = true;

message SimpleTest {
    int64 uid = 1;
    string name = 2 [features.field_presence = EXPLICIT];
    // ... 消息定义的其余部分
}
```

Editions 允许在文件、消息或字段级别对特性行为进行细粒度控制，同时保持与 proto2 和 proto3 的向后兼容性。更多信息请参考 [Protobuf Editions 文档](https://protobuf.dev/editions/overview/)。

其他资源
----------------
关于 Protocol Buffers 的更多信息，请参考：
- [语言指南（proto2）](https://developers.google.com/protocol-buffers/docs/proto)
- [语言指南（proto3）](https://developers.google.com/protocol-buffers/docs/proto3)
- [语言指南（Editions）](https://protobuf.dev/programming-guides/editions/) - 了解新的 Editions 语法
- [Protobuf Editions 概览](https://protobuf.dev/editions/overview/) - 了解 Editions 的动机和优势
