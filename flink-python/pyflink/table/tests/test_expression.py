################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################
import datetime
import unittest

from py4j.protocol import Py4JJavaError

from pyflink.table import DataTypes
from pyflink.table.expression import TimeIntervalUnit, TimePointUnit, JsonExistsOnError, \
    JsonValueOnEmptyOrError, JsonType, JsonQueryWrapper, JsonQueryOnEmptyOrError, JsonOnNull
from pyflink.table.expressions import (col, lit, range_, and_, or_, current_date,
                                       current_time, current_timestamp, current_database,
                                       local_timestamp, local_time, temporal_overlaps, date_format,
                                       timestamp_diff, array, row, map_, row_interval, pi, e,
                                       rand, rand_integer, atan2, negative, concat, concat_ws, uuid,
                                       null_of, log, if_then_else, with_columns, call,
                                       to_timestamp_ltz, from_unixtime, to_date, to_timestamp,
                                       convert_tz, unix_timestamp, uuid_v4, uuid_v7, descriptor,
                                       object_of, json_object, json_array, not_, is_nan,
                                       current_watermark, without_columns, json_string,
                                       json_object_agg, json_array_agg, call_sql, source_watermark,
                                       coalesce, map_from_arrays, with_all_columns, lag, lead)
from pyflink.testing.test_case_utils import PyFlinkTestCase


class PyFlinkBatchExpressionTests(PyFlinkTestCase):

    def test_expression(self):
        expr1 = col('a')
        expr2 = col('b')
        expr3 = col('c')
        expr4 = col('d')
        expr5 = lit(10)

        # comparison functions
        self.assertEqual('equals(a, b)', str(expr1 == expr2))
        self.assertEqual('mod(2, b)', str(2 % expr2))
        self.assertEqual('notEquals(a, b)', str(expr1 != expr2))
        self.assertEqual('lessThan(a, b)', str(expr1 < expr2))
        self.assertEqual('lessThanOrEqual(a, b)', str(expr1 <= expr2))
        self.assertEqual('greaterThan(a, b)', str(expr1 > expr2))
        self.assertEqual('greaterThanOrEqual(a, b)', str(expr1 >= expr2))
        self.assertEqual('in(a, array(1, 2))', str(expr1.in_([1, 2])))
        self.assertEqual('in(a, 1, array(2, 3))', str(expr1.in_(1, [2, 3])))
        self.assertEqual('in(a, array(1, 2))', str(expr1.in_((1, 2))))
        self.assertEqual("in(a, map('k', 1))", str(expr1.in_({'k': 1})))
        self.assertEqual('in(a, array(array(1), array(2)))', str(expr1.in_([[1], [2]])))
        self.assertEqual('IS_NAN(a)', str(expr1.is_nan))
        self.assertEqual('IFNULL(a, 1)', str(expr1.if_null(1)))

        # logic functions
        self.assertEqual('and(a, b)', str(expr1 & expr2))
        self.assertEqual('or(a, b)', str(expr1 | expr2))
        self.assertEqual('isNotTrue(a)', str(expr1.is_not_true))
        self.assertEqual('not(a)', str(~expr1))

        # arithmetic functions
        self.assertEqual('plus(a, b)', str(expr1 + expr2))
        self.assertEqual('plus(2, b)', str(2 + expr2))
        self.assertEqual('plus(cast(b, DATE), 2)', str(expr2.to_date + 2))
        self.assertEqual('minus(a, b)', str(expr1 - expr2))
        self.assertEqual('minus(cast(b, DATE), 2)', str(expr2.to_date - 2))
        self.assertEqual('times(a, b)', str(expr1 * expr2))
        self.assertEqual('divide(a, b)', str(expr1 / expr2))
        self.assertEqual('mod(a, b)', str(expr1 % expr2))
        self.assertEqual('power(a, b)', str(expr1 ** expr2))
        self.assertEqual('minusPrefix(a)', str(-expr1))

        self.assertEqual('exp(a)', str(expr1.exp))
        self.assertEqual('log10(a)', str(expr1.log10))
        self.assertEqual('log2(a)', str(expr1.log2))
        self.assertEqual('ln(a)', str(expr1.ln))
        self.assertEqual('log(a)', str(expr1.log()))
        self.assertEqual('cosh(a)', str(expr1.cosh))
        self.assertEqual('sinh(a)', str(expr1.sinh))
        self.assertEqual('sin(a)', str(expr1.sin))
        self.assertEqual('cos(a)', str(expr1.cos))
        self.assertEqual('tan(a)', str(expr1.tan))
        self.assertEqual('cot(a)', str(expr1.cot))
        self.assertEqual('asin(a)', str(expr1.asin))
        self.assertEqual('acos(a)', str(expr1.acos))
        self.assertEqual('atan(a)', str(expr1.atan))
        self.assertEqual('tanh(a)', str(expr1.tanh))
        self.assertEqual('degrees(a)', str(expr1.degrees))
        self.assertEqual('radians(a)', str(expr1.radians))
        self.assertEqual('sqrt(a)', str(expr1.sqrt))
        self.assertEqual('abs(a)', str(expr1.abs))
        self.assertEqual('abs(a)', str(abs(expr1)))
        self.assertEqual('sign(a)', str(expr1.sign))
        self.assertEqual('round(a, b)', str(expr1.round(expr2)))
        self.assertEqual('between(a, b, c)', str(expr1.between(expr2, expr3)))
        self.assertEqual('notBetween(a, b, c)', str(expr1.not_between(expr2, expr3)))
        self.assertEqual('ifThenElse(a, b, c)', str(expr1.then(expr2, expr3)))

        self.assertEqual('isNull(a)', str(expr1.is_null))
        self.assertEqual('isNotNull(a)', str(expr1.is_not_null))
        self.assertEqual('isTrue(a)', str(expr1.is_true))
        self.assertEqual('isFalse(a)', str(expr1.is_false))
        self.assertEqual('isNotTrue(a)', str(expr1.is_not_true))
        self.assertEqual('isNotFalse(a)', str(expr1.is_not_false))
        self.assertEqual('distinct(a)', str(expr1.distinct))
        self.assertEqual('sum(a)', str(expr1.sum))
        self.assertEqual('sum0(a)', str(expr1.sum0))
        self.assertEqual('min(a)', str(expr1.min))
        self.assertEqual('max(a)', str(expr1.max))
        self.assertEqual('count(a)', str(expr1.count))
        self.assertEqual('avg(a)', str(expr1.avg))
        self.assertEqual('first_value(a)', str(expr1.first_value))
        self.assertEqual('last_value(a)', str(expr1.last_value))
        self.assertEqual("listAgg(a, ',')", str(expr1.list_agg(",")))
        self.assertEqual('stddevPop(a)', str(expr1.stddev_pop))
        self.assertEqual('stddevSamp(a)', str(expr1.stddev_samp))
        self.assertEqual('varPop(a)', str(expr1.var_pop))
        self.assertEqual('varSamp(a)', str(expr1.var_samp))
        self.assertEqual('collect(a)', str(expr1.collect))
        self.assertEqual('ARRAY_AGG(a)', str(expr1.array_agg))
        self.assertEqual("as(a, 'a', 'b', 'c')", str(expr1.alias('a', 'b', 'c')))
        self.assertEqual('cast(a, INT)', str(expr1.cast(DataTypes.INT())))
        self.assertEqual('asc(a)', str(expr1.asc))
        self.assertEqual('desc(a)', str(expr1.desc))
        self.assertEqual('in(a, b, c, d)', str(expr1.in_(expr2, expr3, expr4)))
        self.assertEqual('start(a)', str(expr1.start))
        self.assertEqual('end(a)', str(expr1.end))
        self.assertEqual('bin(a)', str(expr1.bin))
        self.assertEqual('hex(a)', str(expr1.hex))
        self.assertEqual("UNHEX(a)", str(expr1.unhex))
        self.assertEqual('truncate(a, 3)', str(expr1.truncate(3)))
        self.assertEqual('PERCENTILE(a, 0.5)', str(expr1.percentile(0.5)))
        self.assertEqual('PERCENTILE(a, 0.5, b)',
                         str(expr1.percentile(0.5, expr2)))
        self.assertEqual('PERCENTILE(a, array(0.1, 0.5))', str(expr1.percentile(array(0.1, 0.5))))
        self.assertEqual('PERCENTILE(a, array(0.1, 0.5), b)',
                         str(expr1.percentile(array(0.1, 0.5), expr2)))
        self.assertEqual("ASSIGNMENT('a2', a)", str(expr1.as_argument('a2')))
        self.assertEqual("ASSIGNMENT('a', 10)", str(expr5.as_argument('a')))

        # string functions
        self.assertEqual('substring(a, b)', str(expr1.substring(expr2)))
        self.assertEqual('substring(a, b, 3)', str(expr1.substring(expr2, 3)))
        self.assertEqual('substr(a, b)', str(expr1.substr(expr2)))
        self.assertEqual('substr(a, b, 3)', str(expr1.substr(expr2, 3)))
        self.assertEqual("trim(true, false, ' ', a)", str(expr1.trim_leading()))
        self.assertEqual("trim(false, true, ' ', a)", str(expr1.trim_trailing()))
        self.assertEqual("trim(true, true, ' ', a)", str(expr1.trim()))
        self.assertEqual('replace(a, b, c)', str(expr1.replace(expr2, expr3)))
        self.assertEqual('charLength(a)', str(expr1.char_length))
        self.assertEqual('upper(a)', str(expr1.upper_case))
        self.assertEqual('lower(a)', str(expr1.lower_case))
        self.assertEqual('initCap(a)', str(expr1.init_cap))
        self.assertEqual("LIKE(a, 'Jo_n%')", str(expr1.like('Jo_n%')))
        self.assertEqual("LIKE(a, 'Jo_n%', '\\')", str(expr1.like('Jo_n%', '\\')))
        self.assertEqual("similar(a, 'A+')", str(expr1.similar('A+')))
        self.assertEqual('position(a, b)', str(expr1.position(expr2)))
        self.assertEqual('lpad(a, 4, b)', str(expr1.lpad(4, expr2)))
        self.assertEqual('rpad(a, 4, b)', str(expr1.rpad(4, expr2)))
        self.assertEqual('overlay(a, b, 6, 2)', str(expr1.overlay(expr2, 6, 2)))
        self.assertEqual('fromBase64(a)', str(expr1.from_base64))
        self.assertEqual('toBase64(a)', str(expr1.to_base64))
        self.assertEqual('ascii(a)', str(expr1.ascii))
        self.assertEqual('chr(a)', str(expr1.chr))
        self.assertEqual("decode(a, 'utf-8')", str(expr1.decode('utf-8')))
        self.assertEqual("encode(a, 'utf-8')", str(expr1.encode('utf-8')))
        self.assertEqual('left(a, 2)', str(expr1.left(2)))
        self.assertEqual('right(a, 2)', str(expr1.right(2)))
        self.assertEqual('instr(a, b)', str(expr1.instr(expr2)))
        self.assertEqual('locate(a, b)', str(expr1.locate(expr2)))
        self.assertEqual('locate(a, b, 2)', str(expr1.locate(expr2, 2)))
        self.assertEqual('parseUrl(a, b)', str(expr1.parse_url(expr2)))
        self.assertEqual("parseUrl(a, b, 'query')", str(expr1.parse_url(expr2, 'query')))
        self.assertEqual('ltrim(a)', str(expr1.ltrim()))
        self.assertEqual('ltrim(a, b)', str(expr1.ltrim(expr2)))
        self.assertEqual('rtrim(a)', str(expr1.rtrim()))
        self.assertEqual('rtrim(a, b)', str(expr1.rtrim(expr2)))
        self.assertEqual('repeat(a, 3)', str(expr1.repeat(3)))
        self.assertEqual("over(a, 'w')", str(expr1.over('w')))
        self.assertEqual('reverse(a)', str(expr1.reverse))
        self.assertEqual("splitIndex(a, ',', 3)", str(expr1.split_index(',', 3)))
        self.assertEqual("strToMap(a)", str(expr1.str_to_map()))
        self.assertEqual("strToMap(a, ';', ':')", str(expr1.str_to_map(';', ':')))
        self.assertEqual("ELT(1, a)", str(lit(1).elt(expr1)))
        self.assertEqual('ELT(3, a, b, c)', str(lit(3).elt(expr1, expr2, expr3)))
        self.assertEqual('ELT(1, a, array(1, 2))', str(lit(1).elt(expr1, [1, 2])))
        self.assertEqual("PRINTF('%d %s', a, b)", str(lit("%d %s").printf(expr1, expr2)))
        self.assertEqual("PRINTF('%d %s', a, array(1, 2))",
                         str(lit("%d %s").printf(expr1, [1, 2])))
        self.assertEqual('concat(a, b)', str(expr1.concat(expr2)))
        self.assertEqual('BTRIM(a)', str(expr1.btrim()))
        self.assertEqual("BTRIM(a, 'x')", str(expr1.btrim('x')))
        self.assertEqual("TRANSLATE3(a, 'ab', 'cd')", str(expr1.translate('ab', 'cd')))
        self.assertEqual("SPLIT(a, ',')", str(expr1.split(',')))
        self.assertEqual('URL_DECODE(a)', str(expr1.url_decode()))
        self.assertEqual('URL_ENCODE(a)', str(expr1.url_encode()))
        self.assertEqual("STARTSWITH(a, b)", str(expr1.starts_with(expr2)))
        self.assertEqual("ENDSWITH(a, b)", str(expr1.ends_with(expr2)))

        # ip address functions
        self.assertEqual("INET_ATON(a)", str(expr1.inet_aton()))
        self.assertEqual("INET_NTOA(a)", str(expr1.inet_ntoa()))

        # utf-8 validation functions
        self.assertEqual("IS_VALID_UTF8(a)", str(expr1.is_valid_utf8))
        self.assertEqual("MAKE_VALID_UTF8(a)", str(expr1.make_valid_utf8))

        # regexp functions
        self.assertEqual("REGEXP(a, b)", str(expr1.regexp(expr2)))
        self.assertEqual("REGEXP_COUNT(a, b)", str(expr1.regexp_count(expr2)))
        self.assertEqual('REGEXP_EXTRACT(a, b)', str(expr1.regexp_extract(expr2)))
        self.assertEqual('REGEXP_EXTRACT(a, b, 3)', str(expr1.regexp_extract(expr2, 3)))
        self.assertEqual('REGEXP_EXTRACT_ALL(a, b)', str(expr1.regexp_extract_all(expr2)))
        self.assertEqual('REGEXP_EXTRACT_ALL(a, b, 3)', str(expr1.regexp_extract_all(expr2, 3)))
        self.assertEqual("REGEXP_REPLACE(a, b, 'abc')", str(expr1.regexp_replace(expr2, 'abc')))
        self.assertEqual("REGEXP_INSTR(a, b)", str(expr1.regexp_instr(expr2)))
        self.assertEqual("REGEXP_SUBSTR(a, b)", str(expr1.regexp_substr(expr2)))

        # temporal functions
        self.assertEqual('cast(a, DATE)', str(expr1.to_date))
        self.assertEqual('cast(a, TIME(0))', str(expr1.to_time))
        self.assertEqual('cast(a, TIMESTAMP(3))', str(expr1.to_timestamp))
        self.assertEqual('extract(YEAR, a)', str(expr1.extract(TimeIntervalUnit.YEAR)))
        self.assertEqual('floor(a, YEAR)', str(expr1.floor(TimeIntervalUnit.YEAR)))
        self.assertEqual('ceil(a)', str(expr1.ceil()))

        # advanced type helper functions
        self.assertEqual("get(a, 'col')", str(expr1.get('col')))
        self.assertEqual('flatten(a)', str(expr1.flatten))
        self.assertEqual('at(a, 0)', str(expr1.at(0)))
        self.assertEqual('cardinality(a)', str(expr1.cardinality))
        self.assertEqual('element(a)', str(expr1.element))
        self.assertEqual('TRY_CAST(a, INT)', str(expr1.try_cast(DataTypes.INT())))

        # collection functions
        self.assertEqual('ARRAY_APPEND(a, 1)', str(expr1.array_append(1)))
        self.assertEqual('ARRAY_CONCAT(a)', str(expr1.array_concat()))
        self.assertEqual('ARRAY_CONTAINS(a, 1)', str(expr1.array_contains(1)))
        self.assertEqual('ARRAY_DISTINCT(a)', str(expr1.array_distinct()))
        self.assertEqual('ARRAY_EXCEPT(a, b)', str(expr1.array_except(expr2)))
        self.assertEqual('ARRAY_INTERSECT(a, b)', str(expr1.array_intersect(expr2)))
        self.assertEqual('ARRAY_MAX(a)', str(expr1.array_max()))
        self.assertEqual('ARRAY_MIN(a)', str(expr1.array_min()))
        self.assertEqual('ARRAY_POSITION(a, 1)', str(expr1.array_position(1)))
        self.assertEqual('ARRAY_PREPEND(a, 1)', str(expr1.array_prepend(1)))
        self.assertEqual('ARRAY_REMOVE(a, 1)', str(expr1.array_remove(1)))
        self.assertEqual('ARRAY_REVERSE(a)', str(expr1.array_reverse()))
        self.assertEqual('ARRAY_SLICE(a, 1)', str(expr1.array_slice(1)))
        self.assertEqual('ARRAY_SLICE(a, 1, 2)', str(expr1.array_slice(1, 2)))
        self.assertEqual('ARRAY_UNION(a, b)', str(expr1.array_union(expr2)))
        self.assertEqual("MAP_CONTAINS_KEY(a, 'k')", str(expr1.map_contains_key('k')))
        self.assertEqual('MAP_ENTRIES(a)', str(expr1.map_entries))
        self.assertEqual('MAP_FROM_ENTRIES(a)', str(expr1.map_from_entries))
        self.assertEqual('MAP_KEYS(a)', str(expr1.map_keys))
        self.assertEqual('MAP_VALUES(a)', str(expr1.map_values))
        self.assertEqual('MAP_UNION(a)', str(expr1.map_union()))
        self.assertEqual('MAP_UNION(a, b, c)', str(expr1.map_union(expr2, expr3)))

        # time definition functions
        self.assertEqual('rowtime(a)', str(expr1.rowtime))
        self.assertEqual('proctime(a)', str(expr1.proctime))
        self.assertEqual('120', str(expr5.year))
        self.assertEqual('120', str(expr5.years))
        self.assertEqual('30', str(expr5.quarter))
        self.assertEqual('30', str(expr5.quarters))
        self.assertEqual('10', str(expr5.month))
        self.assertEqual('10', str(expr5.months))
        self.assertEqual('6048000000', str(expr5.week))
        self.assertEqual('6048000000', str(expr5.weeks))
        self.assertEqual('864000000', str(expr5.day))
        self.assertEqual('864000000', str(expr5.days))
        self.assertEqual('36000000', str(expr5.hour))
        self.assertEqual('36000000', str(expr5.hours))
        self.assertEqual('600000', str(expr5.minute))
        self.assertEqual('600000', str(expr5.minutes))
        self.assertEqual('10000', str(expr5.second))
        self.assertEqual('10000', str(expr5.seconds))
        self.assertEqual('10', str(expr5.milli))
        self.assertEqual('10', str(expr5.millis))

        # hash functions
        self.assertEqual('md5(a)', str(expr1.md5))
        self.assertEqual('sha1(a)', str(expr1.sha1))
        self.assertEqual('sha224(a)', str(expr1.sha224))
        self.assertEqual('sha256(a)', str(expr1.sha256))
        self.assertEqual('sha384(a)', str(expr1.sha384))
        self.assertEqual('sha512(a)', str(expr1.sha512))
        self.assertEqual('sha2(a, 224)', str(expr1.sha2(224)))

        # json functions
        self.assertEqual("IS_JSON('42')", str(lit('42').is_json()))
        self.assertEqual("IS_JSON('42', SCALAR)", str(lit('42').is_json(JsonType.SCALAR)))

        self.assertEqual("JSON_EXISTS('{}', '$.x')", str(lit('{}').json_exists('$.x')))
        self.assertEqual("JSON_EXISTS('{}', '$.x', FALSE)",
                         str(lit('{}').json_exists('$.x', JsonExistsOnError.FALSE)))

        self.assertEqual("JSON_VALUE('{}', '$.x', STRING, NULL, null, NULL, null)",
                         str(lit('{}').json_value('$.x')))
        self.assertEqual("JSON_VALUE('{}', '$.x', INT, DEFAULT, 42, ERROR, null)",
                         str(lit('{}').json_value('$.x', DataTypes.INT(),
                                                  JsonValueOnEmptyOrError.DEFAULT, 42,
                                                  JsonValueOnEmptyOrError.ERROR, None)))

        self.assertEqual("JSON_QUERY('{}', '$.x', STRING, WITHOUT_ARRAY, NULL, EMPTY_ARRAY)",
                         str(lit('{}').json_query('$.x', JsonQueryWrapper.WITHOUT_ARRAY,
                                                  JsonQueryOnEmptyOrError.NULL,
                                                  JsonQueryOnEmptyOrError.EMPTY_ARRAY)))

        self.assertEqual('JSON_QUOTE(a)', str(expr1.json_quote()))
        self.assertEqual('JSON_UNQUOTE(a)', str(expr1.json_unquote()))
        self.assertEqual('JSON_LENGTH(a)', str(expr1.json_length()))
        self.assertEqual("JSON_LENGTH(a, '$.x')", str(expr1.json_length('$.x')))
        self.assertEqual('JSON_TYPE(a)', str(expr1.json_type()))
        self.assertEqual("JSON_TYPE(a, '$.x')", str(expr1.json_type('$.x')))
        self.assertEqual('PARSE_JSON(a)', str(expr1.parse_json()))
        self.assertEqual('PARSE_JSON(a, true)', str(expr1.parse_json(True)))
        self.assertEqual('TRY_PARSE_JSON(a)', str(expr1.try_parse_json()))
        self.assertEqual('TRY_PARSE_JSON(a, false)', str(expr1.try_parse_json(False)))

        # structured type functions
        self.assertEqual("OBJECT_UPDATE(a, 'name', 'Alice', 'age', b)",
                         str(expr1.object_update('name', 'Alice', 'age', expr2)))

        # xml functions
        self.assertEqual("PARSE_XML(a)", str(expr1.parse_xml()))
        self.assertEqual("PARSE_XML(a, true)", str(expr1.parse_xml(True)))
        self.assertEqual("TRY_PARSE_XML(a)", str(expr1.try_parse_xml()))
        self.assertEqual("TRY_PARSE_XML(a, false)", str(expr1.try_parse_xml(False)))
        self.assertEqual("PARSE_XML(a, b)", str(expr1.parse_xml(expr2)))
        self.assertEqual("TRY_PARSE_XML(a, b)", str(expr1.try_parse_xml(expr2)))
        self.assertEqual("XML_STRING(a)", str(expr1.xml_string()))
        self.assertEqual("XML_STRING(a, 'order')", str(expr1.xml_string('order')))

        # variant functions
        self.assertEqual("IS_VALID_VARIANT(a)", str(expr1.is_valid_variant()))
        self.assertEqual("VARIANT_GET(a, '$.x')", str(expr1.variant_get('$.x')))
        self.assertEqual("VARIANT_GET(a, '$.x', 'INT')",
                         str(expr1.variant_get('$.x', DataTypes.INT())))
        self.assertEqual("TRY_VARIANT_GET(a, b)", str(expr1.try_variant_get(expr2)))
        self.assertEqual("TRY_VARIANT_GET(a, '$.x', 'ARRAY<INT>')",
                         str(expr1.try_variant_get('$.x', DataTypes.ARRAY(DataTypes.INT()))))

        # bitmap functions
        self.assertEqual("BITMAP_AND(a, b)", str(expr1.bitmap_and(expr2)))
        self.assertEqual("BITMAP_ANDNOT(a, b)", str(expr1.bitmap_andnot(expr2)))
        self.assertEqual("BITMAP_AND_AGG(a)", str(expr1.bitmap_and_agg()))
        self.assertEqual("BITMAP_AND_CARDINALITY_AGG(a)", str(expr1.bitmap_and_cardinality_agg()))
        self.assertEqual("BITMAP_BUILD(a)", str(expr1.bitmap_build()))
        self.assertEqual("BITMAP_BUILD_AGG(a)", str(expr1.bitmap_build_agg()))
        self.assertEqual("BITMAP_BUILD_CARDINALITY_AGG(a)",
                         str(expr1.bitmap_build_cardinality_agg()))
        self.assertEqual("BITMAP_CARDINALITY(a)", str(expr1.bitmap_cardinality()))
        self.assertEqual("BITMAP_FROM_BYTES(a)", str(expr1.bitmap_from_bytes()))
        self.assertEqual("BITMAP_OR(a, b)", str(expr1.bitmap_or(expr2)))
        self.assertEqual("BITMAP_OR_AGG(a)", str(expr1.bitmap_or_agg()))
        self.assertEqual("BITMAP_OR_CARDINALITY_AGG(a)", str(expr1.bitmap_or_cardinality_agg()))
        self.assertEqual("BITMAP_TO_ARRAY(a)", str(expr1.bitmap_to_array()))
        self.assertEqual("BITMAP_TO_BYTES(a)", str(expr1.bitmap_to_bytes()))
        self.assertEqual("BITMAP_TO_STRING(a)", str(expr1.bitmap_to_string()))
        self.assertEqual("BITMAP_XOR(a, b)", str(expr1.bitmap_xor(expr2)))
        self.assertEqual("BITMAP_XOR_AGG(a)", str(expr1.bitmap_xor_agg()))
        self.assertEqual("BITMAP_XOR_CARDINALITY_AGG(a)", str(expr1.bitmap_xor_cardinality_agg()))

    def test_expressions(self):
        expr1 = col('a')
        expr2 = col('b')
        expr3 = col('c')

        self.assertEqual('10', str(lit(10, DataTypes.INT(False))))
        self.assertEqual('rangeTo(1, 2)', str(range_(1, 2)))
        self.assertEqual('and(a, b, c)', str(and_(expr1, expr2, expr3)))
        self.assertEqual('or(a, b, c)', str(or_(expr1, expr2, expr3)))
        self.assertEqual('not(a)', str(not_(expr1)))
        self.assertEqual('IS_NAN(a)', str(is_nan(expr1)))

        from pyflink.table.expressions import UNBOUNDED_ROW, UNBOUNDED_RANGE, CURRENT_ROW, \
            CURRENT_RANGE
        self.assertEqual('UNBOUNDED_ROW', str(UNBOUNDED_ROW))
        self.assertEqual('UNBOUNDED_RANGE', str(UNBOUNDED_RANGE))
        self.assertEqual('CURRENT_ROW', str(CURRENT_ROW))
        self.assertEqual('CURRENT_RANGE', str(CURRENT_RANGE))
        self.assertEqual('currentDatabase()', str(current_database()))

        self.assertEqual('currentDate()', str(current_date()))
        self.assertEqual('currentTime()', str(current_time()))
        self.assertEqual('currentTimestamp()', str(current_timestamp()))
        self.assertEqual('localTime()', str(local_time()))
        self.assertEqual('localTimestamp()', str(local_timestamp()))
        self.assertEqual("toDate('2018-03-18')", str(to_date('2018-03-18')))
        self.assertEqual("toDate('2018-03-18', 'yyyy-MM-dd')",
                         str(to_date('2018-03-18', 'yyyy-MM-dd')))
        self.assertEqual('TO_TIMESTAMP_LTZ(100)', str(to_timestamp_ltz(100)))
        self.assertEqual("TO_TIMESTAMP_LTZ('2023-01-01 00:00:00')",
                         str(to_timestamp_ltz('2023-01-01 00:00:00')))
        self.assertEqual("TO_TIMESTAMP_LTZ('01/01/2023 00:00:00', 'MM/dd/yyyy HH:mm:ss')",
                         str(to_timestamp_ltz("01/01/2023 00:00:00", "MM/dd/yyyy HH:mm:ss")))
        self.assertEqual("TO_TIMESTAMP_LTZ('2023-01-01 00:00:00', 'yyyy-MM-dd HH:mm:ss', 'UTC')",
                         str(to_timestamp_ltz("2023-01-01 00:00:00", "yyyy-MM-dd HH:mm:ss", "UTC")))
        self.assertEqual("TO_TIMESTAMP_LTZ(123, 0)", str(to_timestamp_ltz(123, 0)))
        self.assertEqual("TO_TIMESTAMP_LTZ(a)", str(to_timestamp_ltz(expr1)))
        self.assertEqual("TO_TIMESTAMP_LTZ(a, 0)", str(to_timestamp_ltz(expr1, 0)))
        self.assertEqual("TO_TIMESTAMP_LTZ(a, 'MM/dd/yyyy HH:mm:ss')",
                         str(to_timestamp_ltz(expr1, "MM/dd/yyyy HH:mm:ss")))
        self.assertEqual("TO_TIMESTAMP_LTZ(a, 'MM/dd/yyyy HH:mm:ss', 'UTC')",
                         str(to_timestamp_ltz(expr1, "MM/dd/yyyy HH:mm:ss", "UTC")))
        self.assertEqual("toTimestamp('1970-01-01 08:01:40')",
                         str(to_timestamp('1970-01-01 08:01:40')))
        self.assertEqual("toTimestamp('1970-01-01 08:01:40', 'yyyy-MM-dd HH:mm:ss')",
                         str(to_timestamp('1970-01-01 08:01:40', 'yyyy-MM-dd HH:mm:ss')))
        self.assertEqual("temporalOverlaps(cast('2:55:00', TIME(0)), 3600000, "
                         "cast('3:30:00', TIME(0)), 7200000)",
                         str(temporal_overlaps(
                             lit("2:55:00").to_time,
                             lit(1).hours,
                             lit("3:30:00").to_time,
                             lit(2).hours)))
        self.assertEqual("dateFormat(time, '%Y, %d %M')",
                         str(date_format(col("time"), "%Y, %d %M")))
        self.assertEqual("timestampDiff(DAY, cast('2016-06-15', DATE), cast('2016-06-18', DATE))",
                         str(timestamp_diff(
                             TimePointUnit.DAY,
                             lit("2016-06-15").to_date,
                             lit("2016-06-18").to_date)))
        self.assertEqual("convertTz('2018-03-14 11:00:00', 'UTC', 'Asia/Shanghai')",
                         str(convert_tz("2018-03-14 11:00:00", "UTC", "Asia/Shanghai")))
        self.assertEqual("fromUnixtime(1)", str(from_unixtime(1)))
        self.assertEqual("fromUnixtime(1, 'yy-MM-dd HH-mm-ss')",
                         str(from_unixtime(1, 'yy-MM-dd HH-mm-ss')))
        self.assertEqual("unixTimestamp()", str(unix_timestamp()))
        self.assertEqual("unixTimestamp('2015-07-24 10:00:00')",
                         str(unix_timestamp('2015-07-24 10:00:00')))
        self.assertEqual("unixTimestamp('2015-07-24 10:00:00', 'yy-MM-dd HH-mm-ss')",
                         str(unix_timestamp('2015-07-24 10:00:00', 'yy-MM-dd HH-mm-ss')))
        self.assertEqual('array(1, 2, 3)', str(array(1, 2, 3)))
        self.assertEqual("row('key1', 1)", str(row("key1", 1)))
        self.assertEqual("map('key1', 1, 'key2', 2, 'key3', 3)",
                         str(map_("key1", 1, "key2", 2, "key3", 3)))
        self.assertEqual('(`a`)', str(descriptor('a')))
        self.assertEqual('(`a`, `b`)', str(descriptor('a', 'b')))
        self.assertEqual("OBJECT_OF('com.example.User')", str(object_of('com.example.User')))
        self.assertEqual("OBJECT_OF('com.example.User', 'name', 'Alice', 'age', a)",
                         str(object_of('com.example.User', 'name', 'Alice', 'age', expr1)))
        self.assertEqual('JSON_OBJECT(NULL)', str(json_object()))
        self.assertEqual("JSON_OBJECT(ABSENT, 'k', a, 'n', null)",
                         str(json_object(JsonOnNull.ABSENT, 'k', expr1, 'n', None)))
        self.assertEqual('JSON_ARRAY(ABSENT)', str(json_array()))
        self.assertEqual('JSON_ARRAY(NULL, a, 1, null)',
                         str(json_array(JsonOnNull.NULL, expr1, 1, None)))
        self.assertEqual('JSON_STRING(a)', str(json_string(expr1)))
        self.assertEqual("JSON_OBJECTAGG_NULL_ON_NULL('k', a)",
                         str(json_object_agg(JsonOnNull.NULL, 'k', expr1)))
        self.assertEqual('JSON_ARRAYAGG_ABSENT_ON_NULL(a)',
                         str(json_array_agg(JsonOnNull.ABSENT, expr1)))
        self.assertEqual('MAP_FROM_ARRAYS(a, b)', str(map_from_arrays(expr1, expr2)))
        self.assertEqual('COALESCE(a, 1, null)', str(coalesce(expr1, 1, None)))
        self.assertEqual('COALESCE(a, array(1, 2))', str(coalesce(expr1, [1, 2])))
        self.assertEqual('lag(a, 1)', str(lag(expr1)))
        self.assertEqual('lag(a, 2, 0)', str(lag(expr1, 2, 0)))
        self.assertEqual('lead(a, 1)', str(lead(expr1)))
        self.assertEqual('lead(a, 2, 0)', str(lead(expr1, 2, 0)))
        self.assertEqual('CURRENT_WATERMARK(a)', str(current_watermark(expr1)))
        self.assertEqual('SOURCE_WATERMARK()', str(source_watermark()))
        self.assertEqual('4', str(row_interval(4)))
        self.assertEqual('pi()', str(pi()))
        self.assertEqual('e()', str(e()))
        self.assertEqual('rand(4)', str(rand(4)))
        self.assertEqual('randInteger(4)', str(rand_integer(4)))
        self.assertEqual('atan2(1, 2)', str(atan2(1, 2)))
        self.assertEqual('minusPrefix(a)', str(negative(expr1)))
        self.assertEqual('concat(a, b, c)', str(concat(expr1, expr2, expr3)))
        self.assertEqual("concat_ws(', ', b, c)", str(concat_ws(', ', expr2, expr3)))
        self.assertEqual('uuid()', str(uuid()))
        self.assertEqual('UUID_V4()', str(uuid_v4()))
        self.assertEqual('UUID_V7()', str(uuid_v7()))
        self.assertEqual('null', str(null_of(DataTypes.BIGINT())))
        self.assertEqual('log(a)', str(log(expr1)))
        self.assertEqual('ifThenElse(a, b, c)', str(if_then_else(expr1, expr2, expr3)))
        self.assertEqual('withColumns(a, b, c)', str(with_columns(expr1, expr2, expr3)))
        self.assertEqual('withoutColumns(a, b, c)', str(without_columns(expr1, expr2, expr3)))
        self.assertEqual('*', str(with_all_columns()))
        self.assertEqual('[a + 1]', str(call_sql('a + 1')))
        self.assertEqual('a.b.c(a)', str(call('a.b.c', expr1)))

    def test_lit_converts_python_values_to_declared_data_types(self):
        test_cases = [
            (1, DataTypes.TINYINT().not_null(), "TINYINT"),
            (1, DataTypes.SMALLINT().not_null(), "SMALLINT"),
            (1, DataTypes.BIGINT().not_null(), "BIGINT"),
            (1.25, DataTypes.FLOAT().not_null(), "FLOAT"),
            (datetime.date(2026, 8, 3), DataTypes.DATE().not_null(), "DATE"),
            (datetime.time(1, 2, 3, 4000), DataTypes.TIME(6).not_null(),
             "TIME_WITHOUT_TIME_ZONE"),
            (datetime.datetime(2026, 8, 3, 1, 2, 3, 4000),
             DataTypes.TIMESTAMP(6).not_null(), "TIMESTAMP_WITHOUT_TIME_ZONE"),
            (datetime.datetime(2026, 8, 3, 1, 2, 3, 4000, datetime.timezone.utc),
             DataTypes.TIMESTAMP_LTZ(6).not_null(), "TIMESTAMP_WITH_LOCAL_TIME_ZONE"),
            (datetime.timedelta(days=1, seconds=2, microseconds=3000),
             DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(6)).not_null(),
             "INTERVAL_DAY_TIME"),
        ]

        for value, data_type, expected_type_root in test_cases:
            with self.subTest(value=value, data_type=data_type):
                literal = lit(value, data_type)._j_expr.toExpr()
                actual_type_root = literal.getOutputDataType() \
                    .getLogicalType().getTypeRoot().name()
                self.assertEqual(expected_type_root, actual_type_root)

    def test_lit_converts_python_values_for_inferred_data_types(self):
        test_cases = [
            (datetime.date(2026, 8, 3), "DATE NOT NULL"),
            (datetime.time(1, 2, 3, 4000), "TIME(3) NOT NULL"),
            (datetime.datetime(2026, 8, 3, 1, 2, 3, 4000),
             "TIMESTAMP(3) NOT NULL"),
            (datetime.datetime(2026, 8, 3, 1, 2, 3, 4000, datetime.timezone.utc),
             "TIMESTAMP(3) NOT NULL"),
            (datetime.timedelta(days=1, seconds=2, microseconds=3000),
             "INTERVAL DAY(1) TO SECOND(3) NOT NULL"),
        ]

        for value, expected_data_type in test_cases:
            with self.subTest(value=value):
                literal = lit(value)._j_expr.toExpr()
                self.assertEqual(expected_data_type, str(literal.getOutputDataType()))

    def test_lit_rejects_unsupported_data_type_before_value_conversion(self):
        with self.assertRaisesRegex(TypeError, "Unsupported data type: INT"):
            lit(1, "INT")

    def test_lit_rejects_binary_scalar_as_constructed_value(self):
        array_type = DataTypes.ARRAY(DataTypes.TINYINT()).not_null()
        row_type = DataTypes.ROW(
            [
                DataTypes.FIELD("a", DataTypes.TINYINT()),
                DataTypes.FIELD("b", DataTypes.TINYINT()),
            ]
        ).not_null()
        for value in [b"a", bytearray(b"a")]:
            with self.subTest(value=value):
                with self.assertRaises(Py4JJavaError):
                    lit([value, []])
                with self.assertRaises(Py4JJavaError):
                    lit([[value], [[]]])
                with self.assertRaises(Py4JJavaError):
                    lit(value, array_type)
                with self.assertRaises(Py4JJavaError):
                    lit(value, row_type)

    def test_lit_rejects_out_of_range_integer_values(self):
        for value, data_type in [
            (128, DataTypes.TINYINT().not_null()),
            (32768, DataTypes.SMALLINT().not_null()),
        ]:
            with self.subTest(value=value, data_type=data_type):
                with self.assertRaises(Py4JJavaError):
                    lit(value, data_type)


if __name__ == "__main__":
    try:
        import xmlrunner

        testRunner = xmlrunner.XMLTestRunner(output='target/test-reports')
    except ImportError:
        testRunner = None
    unittest.main(testRunner=testRunner, verbosity=2)
