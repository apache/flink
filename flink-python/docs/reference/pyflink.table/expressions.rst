.. ################################################################################
     Licensed to the Apache Software Foundation (ASF) under one
     or more contributor license agreements.  See the NOTICE file
     distributed with this work for additional information
     regarding copyright ownership.  The ASF licenses this file
     to you under the Apache License, Version 2.0 (the
     "License"); you may not use this file except in compliance
     with the License.  You may obtain a copy of the License at

         http://www.apache.org/licenses/LICENSE-2.0

     Unless required by applicable law or agreed to in writing, software
     distributed under the License is distributed on an "AS IS" BASIS,
     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
     See the License for the specific language governing permissions and
    limitations under the License.
   ################################################################################


===========
Expressions
===========

Expressions
===========

.. currentmodule:: pyflink.table.expressions

.. autosummary::
    :toctree: api/

    col
    lit
    range_
    and_
    or_
    not_
    is_nan
    current_database
    current_date
    current_time
    current_timestamp
    current_watermark
    local_time
    local_timestamp
    to_date
    to_timestamp
    to_timestamp_ltz
    temporal_overlaps
    date_format
    timestamp_diff
    convert_tz
    from_unixtime
    unix_timestamp
    array
    row
    map_
    map_from_arrays
    descriptor
    object_of
    row_interval
    pi
    e
    rand
    rand_integer
    atan2
    negative
    concat
    concat_ws
    uuid
    uuid_v4
    uuid_v7
    null_of
    log
    source_watermark
    if_then_else
    coalesce
    with_all_columns
    with_columns
    without_columns
    json
    json_string
    json_object
    json_object_agg
    json_array
    json_array_agg
    lag
    lead
    call
    call_sql


Expression
==========

arithmetic functions
--------------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.exp
    Expression.log10
    Expression.log2
    Expression.ln
    Expression.log
    Expression.cosh
    Expression.sinh
    Expression.sin
    Expression.cos
    Expression.tan
    Expression.cot
    Expression.asin
    Expression.acos
    Expression.atan
    Expression.tanh
    Expression.degrees
    Expression.radians
    Expression.sqrt
    Expression.abs
    Expression.sign
    Expression.round
    Expression.between
    Expression.not_between
    Expression.then
    Expression.if_null
    Expression.is_null
    Expression.is_not_null
    Expression.is_nan
    Expression.is_true
    Expression.is_false
    Expression.is_not_true
    Expression.is_not_false
    Expression.distinct
    Expression.sum
    Expression.sum0
    Expression.min
    Expression.max
    Expression.count
    Expression.avg
    Expression.first_value
    Expression.last_value
    Expression.list_agg
    Expression.stddev_pop
    Expression.stddev_samp
    Expression.var_pop
    Expression.var_samp
    Expression.collect
    Expression.array_agg
    Expression.alias
    Expression.as_argument
    Expression.cast
    Expression.try_cast
    Expression.asc
    Expression.desc
    Expression.in_
    Expression.start
    Expression.end
    Expression.bin
    Expression.hex
    Expression.unhex
    Expression.truncate
    Expression.percentile

string functions
----------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.starts_with
    Expression.ends_with
    Expression.substring
    Expression.substr
    Expression.trim_leading
    Expression.trim_trailing
    Expression.trim
    Expression.replace
    Expression.translate
    Expression.char_length
    Expression.upper_case
    Expression.lower_case
    Expression.init_cap
    Expression.like
    Expression.similar
    Expression.position
    Expression.lpad
    Expression.rpad
    Expression.overlay
    Expression.concat
    Expression.regexp
    Expression.regexp_count
    Expression.regexp_replace
    Expression.regexp_extract
    Expression.regexp_extract_all
    Expression.regexp_instr
    Expression.regexp_substr
    Expression.from_base64
    Expression.to_base64
    Expression.ascii
    Expression.chr
    Expression.decode
    Expression.encode
    Expression.is_valid_utf8
    Expression.make_valid_utf8
    Expression.left
    Expression.right
    Expression.instr
    Expression.locate
    Expression.url_decode
    Expression.url_encode
    Expression.inet_aton
    Expression.inet_ntoa
    Expression.parse_url
    Expression.printf
    Expression.ltrim
    Expression.rtrim
    Expression.btrim
    Expression.repeat
    Expression.over
    Expression.reverse
    Expression.split_index
    Expression.str_to_map
    Expression.elt

temporal functions
------------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.to_date
    Expression.to_time
    Expression.to_timestamp
    Expression.extract
    Expression.floor
    Expression.ceil


advanced type helper functions
------------------------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.get
    Expression.flatten
    Expression.at
    Expression.cardinality
    Expression.element
    Expression.array_append
    Expression.array_prepend
    Expression.array_concat
    Expression.array_contains
    Expression.array_distinct
    Expression.array_join
    Expression.array_position
    Expression.array_remove
    Expression.array_reverse
    Expression.array_max
    Expression.array_slice
    Expression.array_min
    Expression.array_sort
    Expression.array_union
    Expression.map_contains_key
    Expression.map_entries
    Expression.map_from_entries
    Expression.map_keys
    Expression.map_union
    Expression.map_values
    Expression.array_except
    Expression.array_intersect
    Expression.split


time definition functions
-------------------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.rowtime
    Expression.proctime
    Expression.year
    Expression.years
    Expression.quarter
    Expression.quarters
    Expression.month
    Expression.months
    Expression.week
    Expression.weeks
    Expression.day
    Expression.days
    Expression.hour
    Expression.hours
    Expression.minute
    Expression.minutes
    Expression.second
    Expression.seconds
    Expression.milli
    Expression.millis


hash functions
--------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.md5
    Expression.sha1
    Expression.sha224
    Expression.sha256
    Expression.sha384
    Expression.sha512
    Expression.sha2


JSON functions
--------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.is_json
    Expression.json_exists
    Expression.json_value
    Expression.json_query
    Expression.json_quote
    Expression.json_unquote
    Expression.json_length
    Expression.json_type

variant functions
-----------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.parse_json
    Expression.try_parse_json
    Expression.parse_xml
    Expression.try_parse_xml
    Expression.variant_get
    Expression.try_variant_get
    Expression.is_valid_variant
    Expression.is_variant_null
    Expression.variant_type
    Expression.variant_keys
    Expression.variant_exists

value modification functions
----------------------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.object_update

Bitmap functions
----------------

.. currentmodule:: pyflink.table.expression

.. autosummary::
    :toctree: api/

    Expression.bitmap_and
    Expression.bitmap_andnot
    Expression.bitmap_and_agg
    Expression.bitmap_and_cardinality_agg
    Expression.bitmap_build
    Expression.bitmap_build_agg
    Expression.bitmap_build_cardinality_agg
    Expression.bitmap_cardinality
    Expression.bitmap_from_bytes
    Expression.bitmap_or
    Expression.bitmap_or_agg
    Expression.bitmap_or_cardinality_agg
    Expression.bitmap_to_array
    Expression.bitmap_to_bytes
    Expression.bitmap_to_string
    Expression.bitmap_xor
    Expression.bitmap_xor_agg
    Expression.bitmap_xor_cardinality_agg
