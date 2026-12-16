---
title: "Geography"
weight: 19
type: docs
bookCollapseSection: true
sqlFunctions: geography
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

# Geography Functions

Geography functions construct `GEOGRAPHY` values and convert them to WKT text or WKB bytes.
Each function returns NULL for a NULL argument. Empty spatial values are non-NULL values.
See [GEOGRAPHY]({{< ref "docs/sql/reference/data-types" >}}#geography) for the type declaration and its coordinate reference system.

{{< sql_functions_zh "geography" >}}

The constructors accept 2D CRS84 longitude/latitude coordinates: longitude must be in
`[-180, 180]` and latitude in `[-90, 90]`. `ST_GEOGFROMTEXT` stores 2D WKB without SRID
metadata. `ST_GEOGFROMWKB` validates the input; `ST_ASWKB` returns the stored bytes unchanged.
PyFlink uses Python `bytes` at WKB boundaries without an additional geospatial dependency.

Spatial predicates, measurements, typed geography literals, spatial joins, and spatial
pruning are not included. Unsupported connector mappings fail explicitly; support for
additional external systems remains separate work. Published-version savepoint restore
coverage is not available yet because GEOGRAPHY has no released serializer baseline.
