---
title: "Date & Time"
weight: 8
type: docs
bookCollapseSection: true
sqlFunctions: temporal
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

# Date & Time Functions

Date and time functions create, extract from, round, shift, format and convert values of the `DATE`, `TIME`, `TIMESTAMP` and `TIMESTAMP_LTZ` types, such as `EXTRACT`, `DATE_FORMAT` and `TIMESTAMPADD`. `LOCALTIME`, `LOCALTIMESTAMP`, `CURRENT_TIME` and `CURRENT_DATE` return the date or time in the session [time zone]({{< ref "docs/sql/timezone" >}}), while `CURRENT_TIMESTAMP`, `NOW()` and `CURRENT_ROW_TIMESTAMP()` return an instant that doesn't depend on the session time zone. The functions that return the current time are evaluated for each row in streaming mode and once per query in batch mode, except `CURRENT_ROW_TIMESTAMP()` and `UNIX_TIMESTAMP()`, which are evaluated for each row in both modes. The units that functions such as `EXTRACT` and `TIMESTAMPDIFF` take are listed [at the end](#时间间隔单位和时间点单位标识符).

{{< sql_functions_zh "temporal" >}}

## 时间间隔单位和时间点单位标识符

下表列出了时间间隔单位和时间点单位标识符。

Ranges such as `DAY TO HOUR` and plurals such as `DAYS` work only after the keyword `INTERVAL` in SQL, in literals and data types, not as the unit of a function such as `EXTRACT`.

| 时间间隔单位                   | 时间点单位                        |
|:-------------------------|:-----------------------------|
| `MILLENNIUM`             |                              |
| `CENTURY`                |                              |
| `DECADE`                 |                              |
| `YEAR(S)`                | `YEAR`                       |
| `YEAR(S) TO MONTH(S)`    |                              |
| `QUARTER(S)`             | `QUARTER`                    |
| `MONTH(S)`               | `MONTH`                      |
| `WEEK(S)`                | `WEEK`                       |
| `DAY(S)`                 | `DAY`                        |
| `DAY(S) TO HOUR(S)`      |                              |
| `DAY(S) TO MINUTE(S)`    |                              |
| `DAY(S) TO SECOND(S)`    |                              |
| `HOUR(S)`                | `HOUR`                       |
| `HOUR(S) TO MINUTE(S)`   |                              |
| `HOUR(S) TO SECOND(S)`   |                              |
| `MINUTE(S)`              | `MINUTE`                     |
| `MINUTE(S) TO SECOND(S)` |                              |
| `SECOND(S)`              | `SECOND`                     |
| `MILLISECOND`            | `MILLISECOND` _（仅适用SQL）_     |
| `MICROSECOND`            | `MICROSECOND` _（仅适用SQL）_     |
| `NANOSECOND`             | `NANOSECOND` _（仅适用SQL）_      |
| `EPOCH`                  |                              |
| `DOY` _（仅适用SQL）_         |                              |
| `DOW` _（仅适用SQL）_         |                              |
| `DAYOFYEAR` _（仅适用SQL）_   |                              |
| `DAYOFWEEK` _（仅适用SQL）_   |                              |
| `ISODOW` _（仅适用SQL）_      |                              |
| `ISOYEAR` _（仅适用SQL）_     |                              |
|                          | `SQL_TSI_YEAR` _（仅适用SQL）_    |
|                          | `SQL_TSI_QUARTER` _（仅适用SQL）_ |
|                          | `SQL_TSI_MONTH` _（仅适用SQL）_   |
|                          | `SQL_TSI_WEEK` _（仅适用SQL）_    |
|                          | `SQL_TSI_DAY` _（仅适用SQL）_     |
|                          | `SQL_TSI_HOUR` _（仅适用SQL）_    |
|                          | `SQL_TSI_MINUTE` _（仅适用SQL）_  |
|                          | `SQL_TSI_SECOND` _（仅适用SQL）_  |

{{< top >}}
