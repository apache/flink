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
from enum import Enum
from typing import Union, TypeVar, Generic, Any

from pyflink import add_version_doc
from pyflink.java_gateway import get_gateway
from pyflink.table.types import (
    DataType,
    DataTypes,
    _TableDataTypeLike,
    _to_java_data_type,
)
from pyflink.util.api_stability_decorators import PublicEvolving
from pyflink.util.java_utils import to_jarray

__all__ = [
    'Expression',
    'TimeIntervalUnit',
    'TimePointUnit',
    'JsonType',
    'JsonExistsOnError',
    'JsonValueOnEmptyOrError',
    'JsonQueryWrapper',
    'JsonQueryOnEmptyOrError'
]

_aggregation_doc = """
{op_desc}

Example:
::

    >>> tab \\
    >>>     .group_by(col("a")) \\
    >>>     .select(col("a"),
    >>>             col("b").sum.alias("d"),
    >>>             col("b").sum0.alias("e"),
    >>>             col("b").min.alias("f"),
    >>>             col("b").max.alias("g"),
    >>>             col("b").count.alias("h"),
    >>>             col("b").avg.alias("i"),
    >>>             col("b").stddev_pop.alias("j"),
    >>>             col("b").stddev_samp.alias("k"),
    >>>             col("b").var_pop.alias("l"),
    >>>             col("b").var_samp.alias("m"),
    >>>             col("b").collect.alias("n"))

.. seealso:: :py:attr:`~Expression.sum`, :py:attr:`~Expression.sum0`, :py:attr:`~Expression.min`,
             :py:attr:`~Expression.max`, :py:attr:`~Expression.count`, :py:attr:`~Expression.avg`,
             :py:attr:`~Expression.stddev_pop`, :py:attr:`~Expression.stddev_samp`,
             :py:attr:`~Expression.var_pop`, :py:attr:`~Expression.var_samp`,
             :py:attr:`~Expression.collect`
"""

_math_log_doc = """
{op_desc}

.. seealso:: :py:attr:`~Expression.log10`, :py:attr:`~Expression.log2`, :py:attr:`~Expression.ln`,
             :func:`~Expression.log`
"""

_math_trigonometric_doc = """
Calculates the {op_desc} of a given number.

.. seealso:: :py:attr:`~Expression.sin`, :py:attr:`~Expression.cos`, :py:attr:`~Expression.sinh`,
             :py:attr:`~Expression.cosh`, :py:attr:`~Expression.tan`, :py:attr:`~Expression.cot`,
             :py:attr:`~Expression.asin`, :py:attr:`~Expression.acos`, :py:attr:`~Expression.atan`,
             :py:attr:`~Expression.tanh`
"""

_string_doc_seealso = """
.. seealso:: :func:`~Expression.trim_leading`, :func:`~Expression.trim_trailing`,
             :func:`~Expression.trim`, :func:`~Expression.replace`,
             :py:attr:`~Expression.char_length`, :py:attr:`~Expression.upper_case`,
             :py:attr:`~Expression.lower_case`, :py:attr:`~Expression.init_cap`,
             :func:`~Expression.like`, :func:`~Expression.similar`,
             :func:`~Expression.position`, :func:`~Expression.lpad`, :func:`~Expression.rpad`,
             :func:`~Expression.overlay`, :func:`~Expression.regexp_replace`,
             :func:`~Expression.regexp_extract`, :func:`~Expression.substring`,
             :py:attr:`~Expression.from_base64`, :py:attr:`~Expression.to_base64`,
             :func:`~Expression.ltrim`, :func:`~Expression.rtrim`, :func:`~Expression.repeat`,
             :func:`~Expression.json_quote`, :func:`~Expression.json_unquote`,
             :func:`~Expression.parse_json`, :func:`~Expression.try_parse_json`,
             :func:`~Expression.parse_xml`, :func:`~Expression.try_parse_xml`
"""

_temporal_doc_seealso = """
.. seealso:: :py:attr:`~Expression.to_date`, :py:attr:`~Expression.to_time`,
             :py:attr:`~Expression.to_timestamp`, :func:`~Expression.extract`,
             :func:`~Expression.floor`, :func:`~Expression.ceil`
"""

_time_doc = """
Creates an interval of the given number of {op_desc}.

The produced expression is of type :func:`~DataTypes.INTERVAL`.

.. seealso:: :py:attr:`~Expression.year`, :py:attr:`~Expression.years`,
             :py:attr:`~Expression.quarter`, :py:attr:`~Expression.quarters`,
             :py:attr:`~Expression.month`, :py:attr:`~Expression.months`,
             :py:attr:`~Expression.week`, :py:attr:`~Expression.weeks`, :py:attr:`~Expression.day`,
             :py:attr:`~Expression.days`, :py:attr:`~Expression.hour`, :py:attr:`~Expression.hours`,
             :py:attr:`~Expression.minute`, :py:attr:`~Expression.minutes`,
             :py:attr:`~Expression.second`, :py:attr:`~Expression.seconds`,
             :py:attr:`~Expression.milli`, :py:attr:`~Expression.millis`
"""

_hash_doc = """
Returns the {op_desc} hash of the string argument; null if string is null.

:return: string of {bit} hexadecimal digits or null.

.. seealso:: :py:attr:`~Expression.md5`, :py:attr:`~Expression.sha1`, :py:attr:`~Expression.sha224`,
             :py:attr:`~Expression.sha256`, :py:attr:`~Expression.sha384`,
             :py:attr:`~Expression.sha512`, :py:attr:`~Expression.sha2`
"""


def _make_math_log_doc():
    math_log_funcs = {
        Expression.log10: "Calculates the base 10 logarithm of the given value.",
        Expression.log2: "Calculates the base 2 logarithm of the given value.",
        Expression.ln: "Calculates the natural logarithm of the given value.",
        Expression.log: "Calculates the natural logarithm of the given value if base is not "
                        "specified. Otherwise, calculates the logarithm of the given value to the "
                        "given base.",
    }

    for func, op_desc in math_log_funcs.items():
        func.__doc__ = _math_log_doc.format(op_desc=op_desc)


def _make_math_trigonometric_doc():
    math_trigonometric_funcs = {
        Expression.cosh: "hyperbolic cosine",
        Expression.sinh: "hyperbolic sine",
        Expression.sin: "sine",
        Expression.cos: "cosine",
        Expression.tan: "tangent",
        Expression.cot: "cotangent",
        Expression.asin: "arc sine",
        Expression.acos: "arc cosine",
        Expression.atan: "arc tangent",
        Expression.tanh: "hyperbolic tangent",
    }

    for func, op_desc in math_trigonometric_funcs.items():
        func.__doc__ = _math_trigonometric_doc.format(op_desc=op_desc)


def _make_aggregation_doc():
    aggregation_funcs = {
        Expression.sum: "Returns the sum of the numeric field across all input values. "
                        "If all values are null, null is returned.",
        Expression.sum0: "Returns the sum of the numeric field across all input values. "
                         "If all values are null, 0 is returned.",
        Expression.min: "Returns the minimum value of field across all input values.",
        Expression.max: "Returns the maximum value of field across all input values.",
        Expression.count: "Returns the number of input rows for which the field is not null.",
        Expression.avg: "Returns the average (arithmetic mean) of the numeric field across all "
                        "input values.",
        Expression.stddev_pop: "Returns the population standard deviation of an expression(the "
                               "square root of var_pop).",
        Expression.stddev_samp: "Returns the sample standard deviation of an expression(the square "
                                "root of var_samp).",
        Expression.var_pop: "Returns the population standard variance of an expression.",
        Expression.var_samp: "Returns the sample variance of a given expression.",
        Expression.collect: "Returns multiset aggregate of a given expression.",
    }

    for func, op_desc in aggregation_funcs.items():
        func.__doc__ = _aggregation_doc.format(op_desc=op_desc)


def _make_string_doc():
    string_funcs = [
        Expression.substring, Expression.trim_leading, Expression.trim_trailing, Expression.trim,
        Expression.replace, Expression.char_length, Expression.upper_case, Expression.lower_case,
        Expression.init_cap, Expression.like, Expression.similar, Expression.position,
        Expression.lpad, Expression.rpad, Expression.overlay, Expression.regexp_replace,
        Expression.regexp_extract, Expression.from_base64, Expression.to_base64,
        Expression.ltrim, Expression.rtrim, Expression.repeat,
        Expression.json_quote, Expression.json_unquote,
        Expression.parse_json, Expression.try_parse_json,
        Expression.parse_xml, Expression.try_parse_xml
    ]

    for func in string_funcs:
        func.__doc__ = func.__doc__ + _string_doc_seealso


def _make_temporal_doc():
    temporal_funcs = [
        Expression.to_date, Expression.to_time, Expression.to_timestamp, Expression.extract,
        Expression.floor, Expression.ceil
    ]

    for func in temporal_funcs:
        func.__doc__ = func.__doc__ + _temporal_doc_seealso


def _make_time_doc():
    time_funcs = {
        Expression.year: "years",
        Expression.years: "years",
        Expression.quarter: "quarters",
        Expression.quarters: "quarters",
        Expression.month: "months",
        Expression.months: "months",
        Expression.week: "weeks",
        Expression.weeks: "weeks",
        Expression.day: "days",
        Expression.days: "days",
        Expression.hour: "hours",
        Expression.hours: "hours",
        Expression.minute: "minutes",
        Expression.minutes: "minutes",
        Expression.second: "seconds",
        Expression.seconds: "seconds",
        Expression.milli: "millis",
        Expression.millis: "millis"
    }

    for func, op_desc in time_funcs.items():
        func.__doc__ = _time_doc.format(op_desc=op_desc)


def _make_hash_doc():
    hash_funcs = {
        Expression.md5: ("MD5", 32),
        Expression.sha1: ("SHA-1", 40),
        Expression.sha224: ("SHA-224", 56),
        Expression.sha256: ("SHA-256", 64),
        Expression.sha384: ("SHA-384", 96),
        Expression.sha512: ("SHA-512", 128)
    }

    for func, (op_desc, bit) in hash_funcs.items():
        func.__doc__ = _hash_doc.format(op_desc=op_desc, bit=bit)


def _add_version_doc():
    for func_name in dir(Expression):
        if not func_name.startswith("_"):
            add_version_doc(getattr(Expression, func_name), "1.12.0")


def _get_java_expression(expr, to_expr: bool = False):
    """
    Returns the Java expression for the given expr. If expr is a Python expression, returns the
    underlying Java expression, otherwise, convert it to a Java expression if to_expr is true.
    """
    if isinstance(expr, Expression):
        return expr._j_expr
    elif to_expr:
        gateway = get_gateway()
        return gateway.jvm.Expressions.lit(expr)
    else:
        return expr


def _unary_op(op_name: str):
    def _(self) -> 'Expression':
        return Expression(getattr(self._j_expr, op_name)())

    return _


def _binary_op(op_name: str, reverse: bool = False):
    def _(self, other) -> 'Expression':
        if reverse:
            return Expression(getattr(_get_java_expression(other, True), op_name)(self._j_expr))
        else:
            return Expression(getattr(self._j_expr, op_name)(_get_java_expression(other)))

    return _


def _ternary_op(op_name: str):
    def _(self, first, second) -> 'Expression':
        return Expression(getattr(self._j_expr, op_name)(
            _get_java_expression(first), _get_java_expression(second)))

    return _


def _varargs_op(op_name: str):
    def _(self, *args) -> 'Expression':
        return Expression(
            getattr(self._j_expr, op_name)(*[_get_java_expression(arg) for arg in args]))

    return _


def _expressions_op(op_name: str):
    def _(self, *args) -> 'Expression':
        from pyflink.table import expressions
        return getattr(expressions, op_name)(self, *[_get_java_expression(arg) for arg in args])

    return _


class TimeIntervalUnit(Enum):
    """
    Units for working with time intervals.

    .. versionadded:: 1.12.0
    """

    YEAR = 0,
    YEAR_TO_MONTH = 1,
    QUARTER = 2,
    MONTH = 3,
    WEEK = 4,
    DAY = 5,
    DAY_TO_HOUR = 6,
    DAY_TO_MINUTE = 7,
    DAY_TO_SECOND = 8,
    HOUR = 9,
    SECOND = 10,
    HOUR_TO_MINUTE = 11,
    HOUR_TO_SECOND = 12,
    MINUTE = 13,
    MINUTE_TO_SECOND = 14

    def _to_j_time_interval_unit(self):
        gateway = get_gateway()
        JTimeIntervalUnit = gateway.jvm.org.apache.flink.table.expressions.TimeIntervalUnit
        return getattr(JTimeIntervalUnit, self.name)


class TimePointUnit(Enum):
    """
    Units for working with points in time.

    .. versionadded:: 1.12.0
    """

    YEAR = 0,
    MONTH = 1,
    DAY = 2,
    HOUR = 3,
    MINUTE = 4,
    SECOND = 5,
    QUARTER = 6,
    WEEK = 7,
    MILLISECOND = 8,
    MICROSECOND = 9

    def _to_j_time_point_unit(self):
        gateway = get_gateway()
        JTimePointUnit = gateway.jvm.org.apache.flink.table.expressions.TimePointUnit
        return getattr(JTimePointUnit, self.name)


class JsonType(Enum):
    """
    Types of JSON objects for is_json().
    """

    VALUE = 0,
    SCALAR = 1,
    ARRAY = 2,
    OBJECT = 3

    def _to_j_json_type(self):
        gateway = get_gateway()
        JJsonType = gateway.jvm.org.apache.flink.table.api.JsonType
        return getattr(JJsonType, self.name)


class JsonExistsOnError(Enum):
    """
    Behavior in case of errors for json_exists().
    """

    TRUE = 0,
    FALSE = 1,
    UNKNOWN = 2,
    ERROR = 3

    def _to_j_json_exists_on_error(self):
        gateway = get_gateway()
        JJsonExistsOnError = gateway.jvm.org.apache.flink.table.api.JsonExistsOnError
        return getattr(JJsonExistsOnError, self.name)


class JsonValueOnEmptyOrError(Enum):
    """
    Behavior in case of emptiness or errors for json_value().
    """

    NULL = 0,
    ERROR = 1,
    DEFAULT = 2

    def _to_j_json_value_on_empty_or_error(self):
        gateway = get_gateway()
        JJsonValueOnEmptyOrError = gateway.jvm.org.apache.flink.table.api.JsonValueOnEmptyOrError
        return getattr(JJsonValueOnEmptyOrError, self.name)


class JsonQueryWrapper(Enum):
    """
    Defines whether and when to wrap the result of json_query() into an array.
    """

    WITHOUT_ARRAY = 0,
    CONDITIONAL_ARRAY = 1,
    UNCONDITIONAL_ARRAY = 2

    def _to_j_json_query_wrapper(self):
        gateway = get_gateway()
        JJsonQueryWrapper = gateway.jvm.org.apache.flink.table.api.JsonQueryWrapper
        return getattr(JJsonQueryWrapper, self.name)


class JsonQueryOnEmptyOrError(Enum):
    """
    Defines the behavior of json_query() in case of emptiness or errors.
    """

    NULL = 0,
    EMPTY_ARRAY = 1,
    EMPTY_OBJECT = 2,
    ERROR = 3

    def _to_j_json_query_on_error_or_empty(self):
        gateway = get_gateway()
        JJsonQueryOnEmptyOrError = gateway.jvm.org.apache.flink.table.api.JsonQueryOnEmptyOrError
        return getattr(JJsonQueryOnEmptyOrError, self.name)


class JsonOnNull(Enum):
    """
    Behavior for entries with a null value for json_object().
    """

    NULL = 0,
    ABSENT = 1

    def _to_j_json_on_null(self):
        gateway = get_gateway()
        JJsonOnNull = gateway.jvm.org.apache.flink.table.api.JsonOnNull
        return getattr(JJsonOnNull, self.name)


T = TypeVar('T')


@PublicEvolving()
class Expression(Generic[T]):
    """
    Expressions represent a logical tree for producing a computation result.
    Expressions might be literal values, function calls, or field references.

    .. versionadded:: 1.12.0
    """

    def __init__(self, j_expr_or_property_name):
        self._j_expr_or_property_name = j_expr_or_property_name

    __abs__ = _unary_op("abs")

    # comparison functions
    __eq__ = _binary_op("isEqual")
    __ne__ = _binary_op("isNotEqual")
    __lt__ = _binary_op("isLess")
    __gt__ = _binary_op("isGreater")
    __le__ = _binary_op("isLessOrEqual")
    __ge__ = _binary_op("isGreaterOrEqual")

    # logic functions
    __and__ = _binary_op("and")
    __or__ = _binary_op("or")
    __invert__ = _unary_op("not")

    __rand__ = _binary_op("and")
    __ror__ = _binary_op("or")

    # arithmetic functions
    __add__ = _binary_op("plus")
    __sub__ = _binary_op("minus")
    __mul__ = _binary_op("times")
    __truediv__ = _binary_op("dividedBy")
    __mod__ = _binary_op("mod")
    __pow__ = _binary_op("power")
    __neg__ = _expressions_op("negative")

    __radd__ = _binary_op("plus", True)
    __rsub__ = _binary_op("minus", True)
    __rmul__ = _binary_op("times")
    __rtruediv__ = _binary_op("dividedBy", True)
    __rmod__ = _binary_op("mod", True)
    __rpow__ = _binary_op("power", True)

    def __str__(self):
        return self._j_expr.asSummaryString()

    def __getattr__(self, name):
        if name == '_j_expr':
            if isinstance(self._j_expr_or_property_name, str):
                gateway = get_gateway()
                return getattr(gateway.jvm.Expressions, self._j_expr_or_property_name)
            else:
                return self._j_expr_or_property_name
        return self.get(name)

    def __getitem__(self, index):
        return self.at(index)

    # ---------------------------- arithmetic functions ----------------------------------

    @property
    def exp(self) -> 'Expression[float]':
        """
        Calculates the Euler's number raised to the given power.
        """
        return _unary_op("exp")(self)

    @property
    def log10(self) -> 'Expression[float]':
        return _unary_op("log10")(self)

    @property
    def log2(self) -> 'Expression[float]':
        return _unary_op("log2")(self)

    @property
    def ln(self) -> 'Expression[float]':
        return _unary_op("ln")(self)

    def log(self, base=None) -> 'Expression[float]':
        if base is None:
            return _unary_op("log")(self)
        else:
            return _binary_op("log")(self, base)

    @property
    def cosh(self) -> 'Expression[float]':
        return _unary_op("cosh")(self)

    @property
    def sinh(self) -> 'Expression[float]':
        return _unary_op("sinh")(self)

    @property
    def sin(self) -> 'Expression[float]':
        return _unary_op("sin")(self)

    @property
    def cos(self) -> 'Expression[float]':
        return _unary_op("cos")(self)

    @property
    def tan(self) -> 'Expression[float]':
        return _unary_op("tan")(self)

    @property
    def cot(self) -> 'Expression[float]':
        return _unary_op("cot")(self)

    @property
    def asin(self) -> 'Expression[float]':
        return _unary_op("asin")(self)

    @property
    def acos(self) -> 'Expression[float]':
        return _unary_op("acos")(self)

    @property
    def atan(self) -> 'Expression[float]':
        return _unary_op("atan")(self)

    @property
    def tanh(self) -> 'Expression[float]':
        return _unary_op("tanh")(self)

    @property
    def degrees(self) -> 'Expression[float]':
        """
        Converts numeric from radians to degrees.

        .. seealso:: :py:attr:`~Expression.radians`
        """
        return _unary_op("degrees")(self)

    @property
    def radians(self) -> 'Expression[float]':
        """
        Converts numeric from degrees to radians.

        .. seealso:: :py:attr:`~Expression.degrees`
        """
        return _unary_op("radians")(self)

    @property
    def sqrt(self) -> 'Expression[float]':
        """
        Calculates the square root of a given value.
        """
        return _unary_op("sqrt")(self)

    @property
    def abs(self) -> 'Expression[T]':
        """
        Calculates the absolute value of given value.
        """
        return _unary_op("abs")(self)

    @property
    def sign(self) -> 'Expression[T]':
        """
        Calculates the signum of a given number.

        e.g. `lit(1.23).sign` leads to `1.00`, `lit(-1.23).sign` leads to `-1.00`.
        """
        return _unary_op("sign")(self)

    def round(self, places: Union[int, 'Expression[int]']):
        """
        Rounds the given number to integer places right to the decimal point.

        e.g. `lit(646.646).round(2)` leads to `646.65`, `lit(646.646).round(3)` leads to `646.646`,
        `lit(646.646).round(0)` leads to `647`, `lit(646.646).round(-2)` leads to `600`.
        """
        return _binary_op("round")(self, places)

    def concat(self, other: Union[str, 'Expression[str]']) -> 'Expression[str]':
        """
        Concatenates two strings.
        """
        return _binary_op("concat")(self, other)

    def between(self, lower_bound, upper_bound) -> 'Expression[bool]':
        """
        Returns true if the given expression is between lower_bound and upper_bound
        (both inclusive). False otherwise. The parameters must be numeric types or identical
        comparable types.

        e.g. `lit(2.1).between(2.1, 2.1)` leads to `true`,
        `lit("2018-05-05").to_date.between(lit("2018-05-01").to_date, lit("2018-05-10").to_date)`
        leads to `true`.

        :param lower_bound: numeric or comparable expression
        :param upper_bound: numeric or comparable expression

        .. seealso:: :func:`~Expression.not_between`
        """
        return _ternary_op("between")(self, lower_bound, upper_bound)

    def not_between(self, lower_bound, upper_bound) -> 'Expression[bool]':
        """
        Returns true if the given expression is not between lower_bound and upper_bound
        (both inclusive). False otherwise. The parameters must be numeric types or identical
        comparable types.

        e.g. `lit(2.1).not_between(2.1, 2.1)` leads to `false`,
        `lit("2018-05-05").to_date.not_between(lit("2018-05-01").to_date,
        lit("2018-05-10").to_date)` leads to `false`.

        :param lower_bound: numeric or comparable expression
        :param upper_bound: numeric or comparable expression

        .. seealso:: :func:`~Expression.between`
        """
        return _ternary_op("notBetween")(self, lower_bound, upper_bound)

    def then(self, if_true, if_false) -> 'Expression':
        """
        Ternary conditional operator that decides which of two other expressions should be evaluated
        based on a evaluated boolean condition.

        e.g. lit(42).is_greater(5).then("A", "B") leads to "A"

        :param if_true: expression to be evaluated if condition holds
        :param if_false: expression to be evaluated if condition does not hold
        """
        return _ternary_op("then")(self, if_true, if_false)

    def if_null(self, null_replacement) -> 'Expression':
        """
        Returns null_replacement if the given expression is null; otherwise the expression is
        returned.

        This function returns a data type that is very specific in terms of nullability. The
        returned type is the common type of both arguments but only nullable if the
        null_replacement is nullable.

        The function allows to pass nullable columns into a function or table that is declared
        with a NOT NULL constraint.

        e.g. col("nullable_column").if_null(5) returns never null.
        """
        return _binary_op("ifNull")(self, null_replacement)

    @property
    def is_null(self) -> 'Expression[bool]':
        """
        Returns true if the given expression is null.

        .. seealso:: :py:attr:`~Expression.is_not_null`
        """
        return _unary_op("isNull")(self)

    @property
    def is_not_null(self) -> 'Expression[bool]':
        """
        Returns true if the given expression is not null.

        .. seealso:: :py:attr:`~Expression.is_null`
        """
        return _unary_op("isNotNull")(self)

    @property
    def is_true(self) -> 'Expression[bool]':
        """
        Returns true if given boolean expression is true. False otherwise (for null and false).

        .. seealso:: :py:attr:`~Expression.is_false`, :py:attr:`~Expression.is_not_true`,
                     :py:attr:`~Expression.is_not_false`
        """
        return _unary_op("isTrue")(self)

    @property
    def is_false(self) -> 'Expression[bool]':
        """
        Returns true if given boolean expression is false. False otherwise (for null and true).

        .. seealso:: :py:attr:`~Expression.is_true`, :py:attr:`~Expression.is_not_true`,
                     :py:attr:`~Expression.is_not_false`
        """
        return _unary_op("isFalse")(self)

    @property
    def is_not_true(self) -> 'Expression[bool]':
        """
        Returns true if given boolean expression is not true (for null and false). False otherwise.

        .. seealso:: :py:attr:`~Expression.is_true`, :py:attr:`~Expression.is_false`,
                     :py:attr:`~Expression.is_not_false`
        """
        return _unary_op("isNotTrue")(self)

    @property
    def is_not_false(self) -> 'Expression[bool]':
        """
        Returns true if given boolean expression is not false (for null and true). False otherwise.

        .. seealso:: :py:attr:`~Expression.is_true`, :py:attr:`~Expression.is_false`,
                     :py:attr:`~Expression.is_not_true`
        """
        return _unary_op("isNotFalse")(self)

    @property
    def is_nan(self) -> 'Expression[bool]':
        """
        Returns true if the given numeric expression is NaN (Not-a-Number).
        """
        return _unary_op("isNan")(self)

    @property
    def distinct(self) -> 'Expression':
        """
        Similar to a SQL distinct aggregation clause such as COUNT(DISTINCT a), declares that an
        aggregation function is only applied on distinct input values.

        Example:
        ::

            >>> tab \\
            >>>     .group_by(col("a")) \\
            >>>     .select(col("a"), col("b").sum.distinct.alias("d"))
        """
        return _unary_op("distinct")(self)

    @property
    def sum(self) -> 'Expression':
        return _unary_op("sum")(self)

    @property
    def sum0(self) -> 'Expression':
        return _unary_op("sum0")(self)

    @property
    def min(self) -> 'Expression':
        return _unary_op("min")(self)

    @property
    def max(self) -> 'Expression':
        return _unary_op("max")(self)

    @property
    def count(self) -> 'Expression':
        return _unary_op("count")(self)

    @property
    def avg(self) -> 'Expression':
        return _unary_op("avg")(self)

    @property
    def first_value(self) -> 'Expression':
        """
        Returns the first value of field across all input values.
        """
        return _unary_op("firstValue")(self)

    @property
    def last_value(self) -> 'Expression':
        """
        Returns the last value of field across all input values.
        """
        return _unary_op("lastValue")(self)

    def list_agg(self, separator: Union[str, 'Expression[str]'] = None) -> 'Expression[str]':
        """
        Concatenates the values of string expressions and places separator values between them.
        The separator is not added at the end of string. The default value of separator is ‘,’.
        """
        if separator is None:
            return _unary_op("listAgg")(self)
        else:
            return _binary_op("listAgg")(self, separator)

    @property
    def stddev_pop(self) -> 'Expression':
        return _unary_op("stddevPop")(self)

    @property
    def stddev_samp(self) -> 'Expression':
        return _unary_op("stddevSamp")(self)

    @property
    def var_pop(self) -> 'Expression':
        return _unary_op("varPop")(self)

    @property
    def var_samp(self) -> 'Expression':
        return _unary_op("varSamp")(self)

    @property
    def collect(self) -> 'Expression':
        return _unary_op("collect")(self)

    @property
    def array_agg(self) -> 'Expression':
        return _unary_op("arrayAgg")(self)

    def alias(self, name: str, *extra_names: str) -> 'Expression[T]':
        """
        Specifies a name for an expression i.e. a field.

        Example:
        ::

            >>> tab.select(col('a').alias('b'))

        :param name: name for one field.
        :param extra_names: additional names if the expression expands to multiple fields
        """
        gateway = get_gateway()
        return _ternary_op("as")(self, name, to_jarray(gateway.jvm.String, extra_names))

    def as_argument(self, name: str) -> 'Expression':
        """
        Converts this expression into a named argument.

        If the function declares a static signature (usually indicated by the "=>" assignment
        operator), the framework is able to reorder named arguments and consider optional arguments
        accordingly, before passing them into the function call.

        .. note::
            Not every function supports named arguments. Named arguments are not available for
            signatures that are overloaded, use varargs, or any other kind of input type strategy.

        Example:
        ::

            >>> table.select(
            ...     call(
            ...         "MyFunction",
            ...         col("my_column").as_argument("input"),
            ...         lit(42).as_argument("threshold")
            ...     )
            ... )
        """
        return _binary_op("asArgument")(self, name)

    def cast(self, data_type: _TableDataTypeLike) -> 'Expression':
        """
        Returns a new value being cast to type type.
        A cast error throws an exception and fails the job.
        When performing a cast operation that may fail, like STRING to INT,
        one should rather use try_cast, in order to handle errors.
        If "table.exec.legacy-cast-behaviour" is enabled, cast behaves like try_cast.

        E.g. lit("4").cast(DataTypes.INT()) returns 42;
        lit(null).cast(DataTypes.STRING()) returns NULL of type STRING;
        lit("non-number").cast(DataTypes.INT()) throws an exception and fails the job.
        """
        return _binary_op("cast")(self, _to_java_data_type(data_type))

    def try_cast(self, data_type: _TableDataTypeLike) -> 'Expression':
        """
        Like cast, but in case of error, returns NULL rather than failing the job.

        E.g. lit("42").try_cast(DataTypes.INT()) returns 42;
        lit(null).try_cast(DataTypes.STRING()) returns NULL of type STRING;
        lit("non-number").cast(DataTypes.INT()) returns NULL of type INT.
        coalesce(lit("non-number").cast(DataTypes.INT()), lit(0)) returns 0 of type INT.
        """
        return _binary_op("tryCast")(self, _to_java_data_type(data_type))

    @property
    def asc(self) -> 'Expression':
        """
        Specifies ascending order of an expression i.e. a field for order_by.

        Example:
        ::

            >>> tab.order_by(col('a').asc)

        .. seealso:: :py:attr:`~Expression.desc`
        """
        return _unary_op("asc")(self)

    @property
    def desc(self) -> 'Expression':
        """
        Specifies descending order of an expression i.e. a field for order_by.

        Example:
        ::

            >>> tab.order_by(col('a').desc)

        .. seealso:: :py:attr:`~Expression.asc`
        """
        return _unary_op("desc")(self)

    def in_(self, first_element_or_table, *remaining_elements) -> 'Expression':
        """
        If first_element_or_table is a Table, Returns true if an expression exists in a given table
        sub-query. The sub-query table must consist of one column. This column must have the same
        data type as the expression.

        .. note::

            This operation is not supported in a streaming environment yet if
            first_element_or_table is a Table.

        Otherwise, Returns true if an expression exists in a given list of expressions. This is a
        shorthand for multiple OR conditions.

        If the testing set contains null, the result will be null if the element can not be found
        and true if it can be found. If the element is null, the result is always null.

        e.g. lit("42").in(1, 2, 3) leads to false.

        Example:
        ::

            >>> tab.where(col("a").in_(1, 2, 3))
            >>> table_a.where(col("x").in_(table_b.select(col("y"))))
        """
        from pyflink.table import Table
        if isinstance(first_element_or_table, Table):
            assert len(remaining_elements) == 0
            return _binary_op("in")(self, first_element_or_table._j_table)
        else:
            gateway = get_gateway()
            ApiExpressionUtils = gateway.jvm.org.apache.flink.table.expressions.ApiExpressionUtils
            remaining_elements = (first_element_or_table, *remaining_elements)
            exprs = [ApiExpressionUtils.objectToExpression(_get_java_expression(e))
                     for e in remaining_elements]
            return _binary_op("in")(self, to_jarray(gateway.jvm.Object, exprs))

    @property
    def start(self) -> 'Expression':
        """
        Returns the start time (inclusive) of a window when applied on a window reference.

        Example:
        ::

            >>> tab.window(Tumble
            >>>         .over(row_interval(2))
            >>>         .on(col("a"))
            >>>         .alias("w")) \\
            >>>     .group_by(col("c"), col("w")) \\
            >>>     .select(col("c"), col("w").start, col("w").end, col("w").proctime)

        .. seealso:: :py:attr:`~Expression.end`
        """
        return _unary_op("start")(self)

    @property
    def end(self) -> 'Expression':
        """
        Returns the end time (exclusive) of a window when applied on a window reference.

        e.g. if a window ends at 10:59:59.999 this property will return 11:00:00.000.

        Example:
        ::

            >>> orders.window(Tumble
            >>>             .over(row_interval(2))
            >>>             .on(col("a"))
            >>>             .alias("w")) \\
            >>>     .group_by(col("c"), col("w")) \\
            >>>     .select(col("c"), col("w").start, col("w").end, col("w").proctime)

        .. seealso:: :py:attr:`~Expression.start`
        """
        return _unary_op("end")(self)

    @property
    def bin(self) -> 'Expression[str]':
        """
        Returns a string representation of an integer numeric value in binary format. Returns null
        if numeric is null. E.g. "4" leads to "100", "12" leads to "1100".

        .. seealso:: :py:attr:`~Expression.hex`
        """
        return _unary_op("bin")(self)

    @property
    def hex(self) -> 'Expression[str]':
        """
        Returns a string representation of an integer numeric value or a string in hex format.
        Returns null if numeric or string is null.

        E.g. a numeric 20 leads to "14", a numeric 100 leads to "64", and a string "hello,world"
        leads to "68656c6c6f2c776f726c64".

        .. seealso:: :py:attr:`~Expression.bin`
        """
        return _unary_op("hex")(self)

    @property
    def unhex(self) -> 'Expression':
        """
        Converts hexadecimal string expr to BINARY.
        If the length of expr is odd, the first character is discarded
        and the result is left padded with a null byte.

        :return: a BINARY. null if expr is null or expr contains non-hex characters.
        """
        return _unary_op("unhex")(self)

    def truncate(self, n: Union[int, 'Expression[int]'] = 0) -> 'Expression[T]':
        """
        Returns a number of truncated to n decimal places.
        If n is 0, the result has no decimal point or fractional part.
        n can be negative to cause n digits left of the decimal point of the value to become zero.
        E.g. truncate(42.345, 2) to 42.34, 42.truncate(-1) to 40
        """
        return _binary_op("truncate")(self, n)

    def percentile(self, percentage, frequency=None) -> 'Expression':
        """
        Returns the exact percentile value of expr at the specified percentage in a group.

        percentage must be a literal numeric value between [0.0, 1.0] or an array of such values.
        If a variable expression is passed to this function, the result will be calculated using
        any one of them. frequency describes how many times expr should be counted, the default
        value is 1.

        If no expr lies exactly at the desired percentile, the result is calculated using linear
        interpolation of the two nearest exprs. If expr or frequency is null, or frequency is not
        positive, the input row will be ignored.

        NOTE: It is recommended to use this function in a window scenario, as it typically offers
        better performance. In a regular group aggregation scenario, users should be aware of the
        performance overhead caused by a full sort triggered by each record.

        :param percentage: A NUMERIC NOT NULL or ARRAY<NUMERIC NOT NULL> NOT NULL expression.
        :param frequency: An optional INTEGER_NUMERIC expression.
        :return: A DOUBLE if percentage is numeric, or an ARRAY<DOUBLE> if percentage is an
                 array. null if percentage is an empty array.
        """
        if frequency is None:
            return _binary_op("percentile")(self, percentage)
        else:
            return _ternary_op("percentile")(self, percentage, frequency)

    # ---------------------------- string functions ----------------------------------

    def starts_with(self, start_expr) -> 'Expression':
        """
        Returns whether expr starts with start_expr. If start_expr is empty, the result is true.
        expr and start_expr should have same type.

        :param start_expr: A STRING or BINARY expression.
        :return: A BOOLEAN.
        """
        return _binary_op("startsWith")(self, start_expr)

    def ends_with(self, end_expr) -> 'Expression':
        """
        Returns whether expr ends with end_expr. If end_expr is empty, the result is true.
        expr and end_expr should have same type.

        :param end_expr: A STRING or BINARY expression.
        :return: A BOOLEAN.
        """
        return _binary_op("endsWith")(self, end_expr)

    def substring(self,
                  begin_index: Union[int, 'Expression[int]'],
                  length: Union[int, 'Expression[int]'] = None) -> 'Expression[str]':
        """
        Creates a substring of the given string at given index for a given length.

        :param begin_index: first character of the substring (starting at 1, inclusive)
        :param length: number of characters of the substring
        """
        if length is None:
            return _binary_op("substring")(self, begin_index)
        else:
            return _ternary_op("substring")(self, begin_index, length)

    def substr(self,
               begin_index: Union[int, 'Expression[int]'],
               length: Union[int, 'Expression[int]'] = None) -> 'Expression[str]':
        """
        Creates a substring of the given string at given index for a given length.

        :param begin_index: first character of the substring (starting at 1, inclusive)
        :param length: number of characters of the substring
        """
        if length is None:
            return _binary_op("substr")(self, begin_index)
        else:
            return _ternary_op("substr")(self, begin_index, length)

    def trim_leading(self, character: Union[str, 'Expression[str]'] = None) -> 'Expression[str]':
        """
        Removes leading space characters from the given string if character is None.
        Otherwise, removes leading specified characters from the given string.
        """
        if character is None:
            return _unary_op("trimLeading")(self)
        else:
            return _binary_op("trimLeading")(self, character)

    def trim_trailing(self, character: Union[str, 'Expression[str]'] = None) -> 'Expression[str]':
        """
        Removes trailing space characters from the given string if character is None.
        Otherwise, removes trailing specified characters from the given string.
        """
        if character is None:
            return _unary_op("trimTrailing")(self)
        else:
            return _binary_op("trimTrailing")(self, character)

    def trim(self, character: Union[str, 'Expression[str]'] = None) -> 'Expression[str]':
        """
        Removes leading and trailing space characters from the given string if character
        is None. Otherwise, removes leading and trailing specified characters from the given string.
        """
        if character is None:
            return _unary_op("trim")(self)
        else:
            return _binary_op("trim")(self, character)

    def replace(self,
                search: Union[str, 'Expression[str]'] = None,
                replacement: Union[str, 'Expression[str]'] = None) -> 'Expression[str]':
        """
        Returns a new string which replaces all the occurrences of the search target
        with the replacement string (non-overlapping).

        e.g. `lit('This is a test String.').replace(' ', '_')` leads to `This_is_a_test_String.`
        """
        return _ternary_op("replace")(self, search, replacement)

    def translate(self, from_str, to_str) -> 'Expression':
        """
        Translate an expr where all characters in from_str have been replaced with those in to_str.
        If to_str has a shorter length than from_str, unmatched characters are removed.
        """
        return _ternary_op("translate")(self, from_str, to_str)

    @property
    def char_length(self) -> 'Expression[int]':
        """
        Returns the length of a string.
        """
        return _unary_op("charLength")(self)

    @property
    def upper_case(self) -> 'Expression[str]':
        """
        Returns all of the characters in a string in upper case using the rules of the default
        locale.
        """
        return _unary_op("upperCase")(self)

    @property
    def lower_case(self) -> 'Expression[str]':
        """
        Returns all of the characters in a string in lower case using the rules of the default
        locale.
        """
        return _unary_op("lowerCase")(self)

    @property
    def init_cap(self) -> 'Expression[str]':
        """
        Converts the initial letter of each word in a string to uppercase. Assumes a
        string containing only [A-Za-z0-9], everything else is treated as whitespace.
        """
        return _unary_op("initCap")(self)

    def like(self,
             pattern: Union[str, 'Expression[str]'] = None,
             escape=None) -> 'Expression[bool]':
        """
        Returns true, if a string matches the specified LIKE pattern.
        e.g. 'Jo_n%' matches all strings that start with 'Jo(arbitrary letter)n'.
        An escape character consisting of a single char can be defined if necessary.
        There is no default escape character.
        """
        if escape is None:
            return _binary_op("like")(self, pattern)
        else:
            return _ternary_op("like")(self, pattern, escape)

    def similar(self, pattern: Union[str, 'Expression[str]'] = None) -> 'Expression[bool]':
        """
        Returns true, if a string matches the specified SQL regex pattern.
        e.g. 'A+' matches all strings that consist of at least one A
        """
        return _binary_op("similar")(self, pattern)

    def position(self, haystack: Union[str, 'Expression[str]'] = None) -> 'Expression[int]':
        """
        Returns the position of string in an other string starting at 1.
        Returns 0 if string could not be found. e.g. lit('a').position('bbbbba') leads to 6.
        """
        return _binary_op("position")(self, haystack)

    def lpad(self,
             length: Union[int, 'Expression[int]'],
             pad: Union[str, 'Expression[str]']) -> 'Expression[str]':
        """
        Returns a string left-padded with the given pad string to a length of len characters.
        If the string is longer than len, the return value is shortened to len characters.
        e.g. lit('hi').lpad(4, '??') returns '??hi', lit('hi').lpad(1, '??') returns 'h'
        """
        return _ternary_op("lpad")(self, length, pad)

    def rpad(self,
             length: Union[int, 'Expression[int]'],
             pad: Union[str, 'Expression[str]']) -> 'Expression[str]':
        """
        Returns a string right-padded with the given pad string to a length of len characters.
        If the string is longer than len, the return value is shortened to len characters.
        e.g. lit('hi').rpad(4, '??') returns 'hi??', lit('hi').rpad(1, '??') returns 'h'
        """
        return _ternary_op("rpad")(self, length, pad)

    def overlay(self,
                new_string: Union[str, 'Expression[str]'],
                starting: Union[int, 'Expression[int]'],
                length: Union[int, 'Expression[int]'] = None) -> 'Expression[str]':
        """
        Replaces a substring of string with a string starting at a position
        (starting at 1). e.g. lit('xxxxxtest').overlay('xxxx', 6) leads to 'xxxxxxxxx'
        lit('xxxxxtest').overlay('xxxx', 6, 2) leads to 'xxxxxxxxxst'
        """
        if length is None:
            return _ternary_op("overlay")(self, new_string, starting)
        else:
            j_expr_new_string = new_string._j_expr \
                if isinstance(new_string, Expression) else new_string
            j_expr_starting = starting._j_expr \
                if isinstance(starting, Expression) else starting
            j_expr_length = length._j_expr \
                if isinstance(length, Expression) else length
            return Expression(getattr(self._j_expr, "overlay")(
                j_expr_new_string, j_expr_starting, j_expr_length))

    def regexp(self, regex: Union[str, 'Expression[str]']) -> 'Expression[str]':
        """
        Returns True if any (possibly empty) substring matches the regular expression,
        otherwise False. Returns None if any of arguments is None.
        """
        return _binary_op("regexp")(self, regex)

    def regexp_count(self, regex) -> 'Expression':
        """
        Returns the number of times str matches the regex pattern.
        regex must be a Java regular expression.
        null if any of the arguments are null or regex is invalid.

        :param regex: A STRING expression with a matching pattern.
        :return: An INTEGER representation of the number of matches.
        """
        return _binary_op("regexpCount")(self, regex)

    def regexp_replace(self,
                       regex: Union[str, 'Expression[str]'],
                       replacement: Union[str, 'Expression[str]']) -> 'Expression[str]':
        """
        Returns a string with all substrings that match the regular expression
        consecutively being replaced.
        """
        return _ternary_op("regexpReplace")(self, regex, replacement)

    def regexp_extract(self,
                       regex: Union[str, 'Expression[str]'],
                       extract_index: Union[int, 'Expression[int]'] = None) -> 'Expression[str]':
        """
        Returns a string extracted with a specified regular expression and a regex match
        group index.
        """
        if extract_index is None:
            return _binary_op("regexpExtract")(self, regex)
        else:
            return _ternary_op("regexpExtract")(self, regex, extract_index)

    def regexp_extract_all(self, regex, extract_index=None) -> 'Expression':
        """
        Extracts all the substrings in str that match the regex expression and correspond to the
        regex group extract_index.
        regex may contain multiple groups. extract_index indicates which regex group to extract and
        starts from 1, also the default value if not specified. 0 means matching the entire
        regular expression.
        null if any of the arguments are null or invalid.

        :param regex: A STRING expression with a matching pattern.
        :param extract_index: An optional INTEGER expression with default 1.
        :return: An ARRAY<STRING> of all the matched substrings.
        """
        if extract_index is None:
            return _binary_op("regexpExtractAll")(self, regex)
        else:
            return _ternary_op("regexpExtractAll")(self, regex, extract_index)

    def regexp_instr(self, regex) -> 'Expression':
        """
        Returns the position of the first substring in str that matches regex.
        Result indexes begin at 1, 0 if there is no match.
        null if any of the arguments are null or regex is invalid.

        :param regex: A STRING expression with a matching pattern.
        :return: An INTEGER representation of the first matched substring index.
        """
        return _binary_op("regexpInstr")(self, regex)

    def regexp_substr(self, regex) -> 'Expression':
        """
        Returns the first substring in str that matches regex.
        null if any of the arguments are null or regex is invalid or pattern is not found.

        :param regex: A STRING expression with a matching pattern.
        :return: A STRING representation of the first matched substring.
        """
        return _binary_op("regexpSubstr")(self, regex)

    @property
    def from_base64(self) -> 'Expression[str]':
        """
        Returns the base string decoded with base64.
        """
        return _unary_op("fromBase64")(self)

    @property
    def to_base64(self) -> 'Expression[str]':
        """
        Returns the base64-encoded result of the input string.
        """
        return _unary_op("toBase64")(self)

    @property
    def ascii(self) -> 'Expression[int]':
        """
        Returns the numeric value of the first character of the input string.
        """
        return _unary_op("ascii")(self)

    @property
    def chr(self) -> 'Expression[str]':
        """
        Returns the ASCII character result of the input integer.
        """
        return _unary_op("chr")(self)

    def decode(self, charset: Union[str, 'Expression[str]']) -> 'Expression[str]':
        """
        Decodes the first argument into a String using the provided character set.
        """
        return _binary_op("decode")(self, charset)

    def encode(self, charset: Union[str, 'Expression[str]']) -> 'Expression[bytes]':
        """
        Encodes the string into a BINARY using the provided character set.
        """
        return _binary_op("encode")(self, charset)

    def left(self, length: Union[int, 'Expression[int]']) -> 'Expression[str]':
        """
        Returns the leftmost integer characters from the input string.
        """
        return _binary_op("left")(self, length)

    def right(self, length: Union[int, 'Expression[int]']) -> 'Expression[str]':
        """
        Returns the rightmost integer characters from the input string.
        """
        return _binary_op("right")(self, length)

    def instr(self, s: Union[str, 'Expression[str]']) -> 'Expression[int]':
        """
        Returns the position of the first occurrence in the input string.
        """
        return _binary_op("instr")(self, s)

    def locate(self, s: Union[str, 'Expression[str]'],
               pos: Union[int, 'Expression[int]'] = None) -> 'Expression[int]':
        """
        Returns the position of the first occurrence in the input string after position integer.
        """
        if pos is None:
            return _binary_op("locate")(self, s)
        else:
            return _ternary_op("locate")(self, s, pos)

    def url_decode(self) -> 'Expression[str]':
        """
        Decodes a given string in 'application/x-www-form-urlencoded' format using the UTF-8
        encoding scheme. If the input is null, or there is an issue with the decoding process
        (such as encountering an illegal escape pattern), or the encoding scheme is not supported,
        the function returns null.
        """
        return _unary_op("urlDecode")(self)

    def url_encode(self) -> 'Expression[str]':
        """
        Translates a string into 'application/x-www-form-urlencoded' format using the UTF-8
        encoding scheme. If the input is null, or there is an issue with the encoding process, or
        the encoding scheme is not supported, will return null.
        """
        return _unary_op("urlEncode")(self)

    def inet_aton(self) -> 'Expression':
        """
        Converts an IPv4 address string to its numeric representation (BIGINT).
        This function follows MySQL INET_ATON behavior.

        The conversion formula is: A * 256^3 + B * 256^2 + C * 256 + D for an IP address A.B.C.D

        Supports MySQL-compatible short-form IPv4 addresses:
          - a — the value is stored directly as an address (value must be in [0, 255])
          - a.b — interpreted as a.0.0.b
          - a.b.c — interpreted as a.b.0.c
          - a.b.c.d — standard dotted-decimal format

        Examples:
          - lit('1').inet_aton() returns 1 (single number)
          - lit('127.0.0.1').inet_aton() returns 2130706433
          - lit('127.1').inet_aton() returns 2130706433 (short-form: 127.0.0.1)
          - lit('0.0.0.0').inet_aton() returns 0

        :return: the numeric representation of the IP address, or null if the input is
                 null or invalid
        """
        return _unary_op("inetAton")(self)

    def inet_ntoa(self) -> 'Expression[str]':
        """
        Converts a numeric IPv4 address representation back to its string format.

        Accepts any integer numeric type (TINYINT, SMALLINT, INT, BIGINT). The input must be
        in the valid IPv4 range [0, 4294967295]. Negative values return null, consistent with
        MySQL's INET_NTOA(-1) = NULL behavior.

        Examples:
          - lit(2130706433).inet_ntoa() returns '127.0.0.1'
          - lit(0).inet_ntoa() returns '0.0.0.0'
          - lit(-1).inet_ntoa() returns null

        :return: the IPv4 address string in dotted-decimal notation, or null if the input is
                 null, negative, or out of valid range
        """
        return _unary_op("inetNtoa")(self)

    @property
    def is_valid_utf8(self) -> 'Expression[bool]':
        """
        Returns true if the input bytes are a well-formed UTF-8 sequence, false otherwise.
        Returns null if the input is null.

        Specifically rejects: truncated multi-byte sequences (missing continuation bytes),
        "overlong" encodings (using more bytes than necessary for the code point), code points
        above the Unicode maximum U+10FFFF, and UTF-16 surrogate values U+D800-U+DFFF (which
        have no UTF-8 representation).
        """
        return _unary_op("isValidUtf8")(self)

    @property
    def make_valid_utf8(self) -> 'Expression[str]':
        """
        Decodes the input bytes as UTF-8, replacing each invalid sequence with the Unicode
        replacement character U+FFFD. The substitution is lossy and irreversible. Returns null
        if the input is null.
        """
        return _unary_op("makeValidUtf8")(self)

    def parse_url(self, part_to_extract: Union[str, 'Expression[str]'],
                  key: Union[str, 'Expression[str]'] = None) -> 'Expression[str]':
        """
        Parse url and return various parameter of the URL.
        If accept any null arguments, return null.
        """
        if key is None:
            return _binary_op("parseUrl")(self, part_to_extract)
        else:
            return _ternary_op("parseUrl")(self, part_to_extract, key)

    def printf(self, *obj) -> 'Expression':
        """
        Returns a formatted string from printf-style format strings.
        The function exploits the java.util.Formatter class with Locale.US.

        :param obj: any expression
        :return: a formatted string. null if format is null or invalid.
        """
        gateway = get_gateway()
        ApiExpressionUtils = gateway.jvm.org.apache.flink.table.expressions.ApiExpressionUtils
        exprs = [ApiExpressionUtils.objectToExpression(_get_java_expression(e))
                 for e in obj]
        return _binary_op("printf")(self, to_jarray(gateway.jvm.Object, exprs))

    def ltrim(self, trim_str=None) -> 'Expression[str]':
        """
        Removes any leading characters within trim_str from str.
        trim_str is set to whitespace by default.
        """
        if trim_str is None:
            return _unary_op("ltrim")(self)
        else:
            return _binary_op("ltrim")(self, trim_str)

    def rtrim(self, trim_str=None) -> 'Expression[str]':
        """
        Removes any trailing characters within trim_str from str.
        trim_str is set to whitespace by default.
        """
        if trim_str is None:
            return _unary_op("rtrim")(self)
        else:
            return _binary_op("rtrim")(self, trim_str)

    def btrim(self, trim_str=None) -> 'Expression':
        """
        Removes any leading and trailing characters within trim_str from str.
        trim_str is set to whitespace by default.
        """
        if trim_str is None:
            return _unary_op("btrim")(self)
        else:
            return _binary_op("btrim")(self, trim_str)

    def repeat(self, n: Union[int, 'Expression[int]']) -> 'Expression[str]':
        """
        Returns a string that repeats the base string n times.
        """
        return _binary_op("repeat")(self, n)

    def over(
        self,
        alias=None,
        *,
        order_by=None,
        partition_by=None,
        rows=None,
        range=None,
    ) -> 'Expression':
        """
        Defines an aggregation over a named Table API window or an inline DataFrame window.

        A positional ``alias`` or ``alias=`` refers to a named Table API window. Inline DataFrame
        windows require ``order_by=`` and can use ``rows`` or ``range``. Matching Table API frame
        constants are also accepted (``*_ROW`` with ``rows``, ``*_RANGE`` with ``range``).

        A scalar ``rows`` value is a positive integer describing the number of preceding rows. A
        scalar ``range`` value is a non-negative :class:`datetime.timedelta` or Flink duration
        string describing the preceding time interval. Both frames can instead be specified as a
        two-element ``(lower, upper)`` tuple. Explicit bounds are created with
        :func:`~pyflink.dataframe.over_window.preceding` and
        :func:`~pyflink.dataframe.over_window.following`, or with matching constants from
        :mod:`pyflink.table.expressions`.

        :param alias: Expression identifying a previously declared Table API OVER window. It
                      cannot be combined with inline window arguments.
        :type alias: Optional[Expression]
        :param order_by: Column name or expression identifying the single ordering time attribute
                         of an inline window.
        :type order_by: Optional[Union[str, Expression]]
        :param partition_by: Optional column name, expression, or non-empty list or tuple of column
                             names and expressions used as partition keys.
        :type partition_by: Optional[Union[str, Expression, List[Union[str, Expression]],
                            Tuple[Union[str, Expression], ...]]]
        :param rows: Optional positive row count or two-element ROW-frame bound tuple.
        :type rows: Optional[Union[int, Expression, Tuple[Union[FrameBoundary, Expression],
                    Union[FrameBoundary, Expression]]]]
        :param range: Optional Flink duration string, :class:`datetime.timedelta`, or two-element
                      RANGE-frame bound tuple.
        :type range: Optional[Union[str, datetime.timedelta, Expression,
                     Tuple[Union[FrameBoundary, Expression],
                     Union[FrameBoundary, Expression]]]]
        :return: An OVER aggregation expression.
        :raises TypeError: If named- and inline-window arguments are combined, a required
                           ``order_by`` is missing, or an argument has an unsupported type.
        :raises ValueError: If ``rows`` and ``range`` are both provided, or a frame bound has an
                            invalid value, direction, or frame kind.

        Given a DataFrame ``df`` containing ``key``, ``amount``, and ``rowtime``::

            >>> import pyflink.dataframe as pf
            >>> from pyflink.table.expressions import CURRENT_ROW, UNBOUNDED_ROW
            >>> result = df.select(
            ...     "key",
            ...     running=pf.col("amount").sum.over(
            ...         order_by="rowtime", partition_by="key",
            ...         rows=(pf.preceding(2), CURRENT_ROW)))

        Table API frame constants can also define the bounds::

            >>> cumulative = pf.col("amount").sum.over(
            ...     order_by="rowtime", rows=(UNBOUNDED_ROW, CURRENT_ROW))

        For an existing named Table API window ``w``::

            >>> pf.col("amount").sum.over(alias=pf.col("w"))

        .. versionchanged:: 2.4.0
           Added inline DataFrame window arguments while preserving named Table API windows.
        """
        if alias is not None and order_by is not None:
            raise TypeError("over() cannot specify both alias and order_by")
        if alias is not None and (
            partition_by is not None or rows is not None or range is not None
        ):
            raise TypeError("over() cannot combine alias with inline window arguments")
        if alias is not None:
            return _binary_op("over")(self, alias)

        if order_by is None:
            raise TypeError("over() missing required argument: order_by")

        from pyflink.table._over_window import _build_over_expression

        return _build_over_expression(
            self,
            order_by,
            partition_by=partition_by,
            rows=rows,
            range_=range,
        )

    @property
    def reverse(self) -> 'Expression[str]':
        """
        Reverse each character in current string.
        """
        return _unary_op("reverse")(self)

    def split_index(self, separator: Union[str, 'Expression[str]'],
                    index: Union[int, 'Expression[int]']) -> 'Expression[str]':
        """
        Split target string with custom separator and pick the index-th(start with 0) result.
        """
        return _ternary_op("splitIndex")(self, separator, index)

    def str_to_map(self, list_delimiter: Union[str, 'Expression[str]'] = None,
                   key_value_delimiter: Union[str, 'Expression[str]'] = None) -> 'Expression[dict]':
        """
        Creates a map by parsing text. Split text into key-value pairs using two delimiters. The
        first delimiter separates pairs, and the second delimiter separates key and value. Both
        list_delimiter and key_value_delimiter are treated as regular expressions.
        Default delimiters are used: ',' as list_delimiter and '=' as key_value_delimiter.
        """
        if list_delimiter is None or key_value_delimiter is None:
            return _unary_op("strToMap")(self)
        else:
            return _ternary_op("strToMap")(self, list_delimiter, key_value_delimiter)

    def elt(self, expr, *exprs) -> 'Expression':
        """
        Returns the index-th expression. null if index is null or out of range.
        index must be an integer between 1 and the number of expressions.

        :param expr: a STRING or BINARY expression
        :param exprs: a STRING or BINARY expression

        :return: result type is the least common type of all expressions.
        """
        gateway = get_gateway()
        ApiExpressionUtils = gateway.jvm.org.apache.flink.table.expressions.ApiExpressionUtils
        expr_list = [ApiExpressionUtils.objectToExpression(_get_java_expression(e))
                     for e in exprs]
        return _ternary_op("elt")(self, expr, to_jarray(gateway.jvm.Object, expr_list))

    # ---------------------------- temporal functions ----------------------------------

    @property
    def to_date(self) -> 'Expression':
        """
        Parses a date string in the form "yyyy-MM-dd" to a SQL Date. It's equivalent to
        `col.cast(DataTypes.DATE())`.

        Example:
        ::

            >>> lit("2016-06-15").to_date
        """
        return _unary_op("toDate")(self)

    @property
    def to_time(self) -> 'Expression':
        """
        Parses a time string in the form "HH:mm:ss" to a SQL Time. It's equivalent to
        `col.cast(DataTypes.TIME())`.

        Example:
        ::

            >>> lit("3:30:00").to_time
        """
        return _unary_op("toTime")(self)

    @property
    def to_timestamp(self) -> 'Expression':
        """
        Parses a timestamp string in the form "yyyy-MM-dd HH:mm:ss[.SSS]" to a SQL Timestamp.
        It's equivalent to `col.cast(DataTypes.TIMESTAMP(3))`.

        Example:
        ::

            >>> lit('2016-06-15 3:30:00.001').to_timestamp
        """
        return _unary_op("toTimestamp")(self)

    def extract(self, time_interval_unit: TimeIntervalUnit) -> 'Expression':
        """
        Extracts parts of a time point or time interval. Returns the part as a long value.
        e.g. `lit("2006-06-05").to_date.extract(TimeIntervalUnit.DAY)` leads to `5`.
        """
        return _binary_op("extract")(
            self, time_interval_unit._to_j_time_interval_unit())

    def floor(self, time_interval_unit: TimeIntervalUnit = None) -> 'Expression':
        """
        If time_interval_unit is specified, it rounds down a time point to the given
        unit, e.g. `lit("12:44:31").to_date.floor(TimeIntervalUnit.MINUTE)` leads to
        `12:44:00`. Otherwise, it calculates the largest integer less than or equal to a
        given number.
        """
        if time_interval_unit is None:
            return _unary_op("floor")(self)
        else:
            return _binary_op("floor")(
                self, time_interval_unit._to_j_time_interval_unit())

    def ceil(self, time_interval_unit: TimeIntervalUnit = None) -> 'Expression':
        """
        If time_interval_unit is specified, it rounds up a time point to the given unit,
        e.g. `lit("12:44:31").to_date.floor(TimeIntervalUnit.MINUTE)` leads to 12:45:00.
        Otherwise, it calculates the smallest integer greater than or equal to a given number.
        """
        if time_interval_unit is None:
            return _unary_op("ceil")(self)
        else:
            return _binary_op("ceil")(
                self, time_interval_unit._to_j_time_interval_unit())

    # ---------------------------- advanced type helper functions -----------------------------

    def get(self, name_or_index: Union[str, int]) -> 'Expression':
        """
        Accesses the field of a Flink composite type (such as Tuple, POJO, etc.) by name or index
        and returns it's value.

        :param name_or_index: name or index of the field (similar to Flink's field expressions)

        .. seealso:: :py:attr:`~Expression.flatten`
        """
        return _binary_op("get")(self, name_or_index)

    @property
    def flatten(self) -> 'Expression':
        """
        Converts a Flink composite type (such as Tuple, POJO, etc.) and all of its direct subtypes
        into a flat representation where every subtype is a separate field.

        .. seealso:: :func:`~Expression.get`
        """
        return _unary_op("flatten")(self)

    def at(self, index) -> 'Expression':
        """
        Accesses the element of an array or map based on a key or an index (starting at 1).

        :param index: index key or position of the element (array index starting at 1)

        .. seealso:: :py:attr:`~Expression.cardinality`, :py:attr:`~Expression.element`
        """
        return _binary_op("at")(self, index)

    @property
    def cardinality(self) -> 'Expression':
        """
        Returns the number of elements of an array or number of entries of a map.

        .. seealso:: :func:`~Expression.at`, :py:attr:`~Expression.element`
        """
        return _unary_op("cardinality")(self)

    @property
    def element(self) -> 'Expression':
        """
        Returns the sole element of an array with a single element. Returns null if the array is
        empty. Throws an exception if the array has more than one element.

        .. seealso:: :func:`~Expression.at`, :py:attr:`~Expression.cardinality`
        """
        return _unary_op("element")(self)

    def array_append(self, addition) -> 'Expression':
        """
        Appends an element to the end of the array and returns the result.

        If the array itself is null, the function will return null. If an element to add is null,
        the null element will be added to the end of the array.
        """
        return _binary_op("arrayAppend")(self, addition)

    def array_contains(self, needle) -> 'Expression':
        """
        Returns whether the given element exists in an array.

        Checking for null elements in the array is supported. If the array itself is null, the
        function will return null. The given element is cast implicitly to the array's element type
        if necessary.
        """
        return _binary_op("arrayContains")(self, needle)

    def array_distinct(self) -> 'Expression':
        """
        Returns an array with unique elements.
        If the array itself is null, the function will return null. Keeps ordering of elements.
        """
        return _binary_op("arrayDistinct")(self)

    def array_position(self, needle) -> 'Expression':
        """
        Returns the position of the first occurrence of element in the given array as int.

        Returns 0 if the given value could not be found in the array. Returns null if either of the
        arguments are null.
        NOTE: that this is not zero based, but 1-based index. The first element in the array
        has index 1.
        """
        return _binary_op("arrayPosition")(self, needle)

    def array_prepend(self, addition) -> 'Expression':
        """
        Appends an element to the beginning of the array and returns the result.

        If the array itself is null, the function will return null. If an element to add is null,
        the null element will be added to the beginning of the array.
        """
        return _binary_op("arrayPrepend")(self, addition)

    def array_remove(self, needle) -> 'Expression':
        """
        Removes all elements that equal to element from array.
        If the array itself is null, the function will return null. Keeps ordering of elements.
        """
        return _binary_op("arrayRemove")(self, needle)

    def array_reverse(self) -> 'Expression':
        """
        Returns an array in reverse order.
        If the array itself is null, the function will return null.
        """
        return _binary_op("arrayReverse")(self)

    def array_slice(self, start_offset, end_offset=None) -> 'Expression':
        """
        Returns a subarray of the input array between 'start_offset' and 'end_offset' inclusive.
        The offsets are 1-based however 0 is also treated as the beginning of the array.
        Positive values are counted from the beginning of the array while negative from the end.
        If 'end_offset' is omitted then this offset is treated as the length of the array.
        If 'start_offset' is after 'end_offset' or both are out of array bounds an empty array will
        be returned.
        Returns null if any input is null.
        """
        if end_offset is None:
            return _binary_op("array_slice")(self, start_offset)
        else:
            return _ternary_op("array_slice")(self, start_offset, end_offset)

    def array_sort(self, ascending_order=None, null_first=None) -> 'Expression':
        """
        Returns the array in sorted order.
        The function sorts an array, defaulting to ascending order with NULLs at the start when
        only the array is input. Specifying ascending_order as true orders the array in ascending
        with NULLs first, and setting it to false orders it in descending with NULLs last.
        Independently, null_first as true moves NULLs to the beginning, and as false to the end,
        irrespective of the sorting order. The function returns null if any input is null.
        """
        if ascending_order and null_first is None:
            return _unary_op("array_sort")(self)
        elif null_first is None:
            return _binary_op("array_sort")(self, ascending_order)
        else:
            return _ternary_op("array_sort")(self, ascending_order, null_first)

    def array_union(self, array) -> 'Expression':
        """
        Returns an array of the elements in the union of array1 and array2, without duplicates.
        If any of the array is null, the function will return null.
        """
        return _binary_op("arrayUnion")(self, array)

    def array_concat(self, *arrays) -> 'Expression':
        """
        Returns an array that is the result of concatenating at least one array.
        This array contains all the elements in the first array, followed by all
        the elements in the second array, and so forth, up to the Nth array.
        If any input array is NULL, the function returns NULL.
        """
        return _binary_op("arrayConcat")(self, *arrays)

    def array_max(self) -> 'Expression':
        """
        Returns the maximum value from the array.
        if array itself is null, the function returns null.
        """
        return _unary_op("arrayMax")(self)

    def array_join(self, delimiter, null_replacement=None) -> 'Expression':
        """
        Returns a string that represents the concatenation of the elements in the given array and
        the elements' data type in the given array is string. The `delimiter` is a string that
        separates each pair of consecutive elements of the array. The optional `null_replacement`
        is a string that replaces null elements in the array. If `null_replacement` is not
        specified, null elements in the array will be omitted from the resulting string.
        Returns null if input array or delimiter or nullReplacement are null.
        """
        if null_replacement is None:
            return _binary_op("array_join")(self, delimiter)
        else:
            return _ternary_op("array_join")(self, delimiter, null_replacement)

    def array_min(self) -> 'Expression':
        """
        Returns the minimum value from the array.
        if array itself is null, the function returns null.
        """
        return _unary_op("arrayMin")(self)

    def array_except(self, array) -> 'Expression':
        """
        Returns an ARRAY that contains the elements from array1 that are not in array2.
        If no elements remain after excluding the elements in array2 from array1,
        the function returns an empty ARRAY. If one or both arguments are NULL,
        the function returns NULL. The order of the elements from array1 is kept
        however the duplicates are removed.
        """
        return _binary_op("arrayExcept")(self, array)

    def array_intersect(self, array) -> 'Expression':
        """
        Returns an ARRAY that contains the elements from array1 that are also in array2,
        without duplicates. If no elements are both in array1 and array2, the function
        returns an empty ARRAY. If one or both arguments are NULL, the function returns NULL.
        The order of the elements from array1 is kept.
        """
        return _binary_op("arrayIntersect")(self, array)

    def split(self, delimiter) -> 'Expression':
        """
        Returns an array of substrings by splitting the input string based on the given delimiter.
        If the delimiter is not found in the string, the original string is returned as the only
        element in the array. If the delimiter is empty, every character in the string is split.
        If the string or delimiter is null, a null value is returned. If the delimiter is found a
        t the beginning or end of the string, or there are contiguous delimiters, then an empty
        string is added to the array.
        """
        return _binary_op("split")(self, delimiter)

    @property
    def map_keys(self) -> 'Expression':
        """
        Returns the keys of the map as an array. No order guaranteed.

        .. seealso:: :py:attr:`~Expression.map_keys`
        """
        return _unary_op("mapKeys")(self)

    def map_union(self, *maps) -> 'Expression':
        """
        Returns a map created by merging at least one map. These maps should have a common map type.
        If there are overlapping keys, the value from 'map2' will overwrite the value from 'map1',
        the value from 'map3' will overwrite the value from 'map2',  the value from 'mapn' will
        overwrite the value from 'map(n-1)'. If any of maps is null, return null.

        .. seealso:: :py:attr:`~Expression.map_union`
        """
        return _binary_op("mapUnion")(self, *maps)

    @property
    def map_values(self) -> 'Expression':
        """
        Returns the values of the map as an array. No order guaranteed.

        .. seealso:: :py:attr:`~Expression.map_values`
        """
        return _unary_op("mapValues")(self)

    @property
    def map_entries(self) -> 'Expression':
        """
        Returns an array of all entries in the given map. No order guaranteed.

        .. seealso:: :py:attr:`~Expression.map_entries`
        """
        return _unary_op("mapEntries")(self)

    @property
    def map_from_entries(self) -> 'Expression':
        """
        Returns a map created from the given array of entries. Each entry must be a row with
        exactly two fields, where the first field becomes the key and the second one the value.

        If there are duplicate keys, the value of the last entry with that key wins; None keys are
        treated as equal and collapse into a single entry. If the array itself or any of its
        entries is None, None is returned.

        Examples:
        ::

            >>> array(row(1, "one"), row(2, "two")).map_from_entries # {1=one, 2=two}
            >>> array(row(1, "one"), row(2, "two"), row(1, "uno")).map_from_entries # {1=uno, 2=two}
        """
        return _unary_op("mapFromEntries")(self)

    def map_contains_key(self, key) -> 'Expression':
        """
        Returns True if the given key exists in the map, False otherwise. Returns None if the map
        is None.

        If the search key is None, the function returns True when the map contains a None key.
        The given key is cast implicitly to the map's key type where Flink's implicit casting
        rules allow it; otherwise the call fails validation.

        Examples:
        ::

            >>> map_("a", 1, "b", 2).map_contains_key("a") # True
            >>> map_("a", 1, "b", 2).map_contains_key("z") # False
            >>> map_(1, "a").map_contains_key(lit(1, DataTypes.TINYINT())) # True
        """
        return _binary_op("mapContainsKey")(self, key)

    # ---------------------------- time definition functions -----------------------------

    @property
    def rowtime(self) -> 'Expression':
        """
        Declares a field as the rowtime attribute for indicating, accessing, and working in
        Flink's event time.

        .. seealso:: :py:attr:`~Expression.rowtime`
        """
        return _unary_op("rowtime")(self)

    @property
    def proctime(self) -> 'Expression':
        """
        Declares a field as the proctime attribute for indicating, accessing, and working in
        Flink's processing time.

        .. seealso:: :py:attr:`~Expression.proctime`
        """
        return _unary_op("proctime")(self)

    @property
    def year(self) -> 'Expression':
        return _unary_op("year")(self)

    @property
    def years(self) -> 'Expression':
        return _unary_op("years")(self)

    @property
    def quarter(self) -> 'Expression':
        return _unary_op("quarter")(self)

    @property
    def quarters(self) -> 'Expression':
        return _unary_op("quarters")(self)

    @property
    def month(self) -> 'Expression':
        return _unary_op("month")(self)

    @property
    def months(self) -> 'Expression':
        return _unary_op("months")(self)

    @property
    def week(self) -> 'Expression':
        return _unary_op("week")(self)

    @property
    def weeks(self) -> 'Expression':
        return _unary_op("weeks")(self)

    @property
    def day(self) -> 'Expression':
        return _unary_op("day")(self)

    @property
    def days(self) -> 'Expression':
        return _unary_op("days")(self)

    @property
    def hour(self) -> 'Expression':
        return _unary_op("hour")(self)

    @property
    def hours(self) -> 'Expression':
        return _unary_op("hours")(self)

    @property
    def minute(self) -> 'Expression':
        return _unary_op("minute")(self)

    @property
    def minutes(self) -> 'Expression':
        return _unary_op("minutes")(self)

    @property
    def second(self) -> 'Expression':
        return _unary_op("second")(self)

    @property
    def seconds(self) -> 'Expression':
        return _unary_op("seconds")(self)

    @property
    def milli(self) -> 'Expression':
        return _unary_op("milli")(self)

    @property
    def millis(self) -> 'Expression':
        return _unary_op("millis")(self)

    # ---------------------------- hash functions -----------------------------

    @property
    def md5(self) -> 'Expression[str]':
        return _unary_op("md5")(self)

    @property
    def sha1(self) -> 'Expression[str]':
        return _unary_op("sha1")(self)

    @property
    def sha224(self) -> 'Expression[str]':
        return _unary_op("sha224")(self)

    @property
    def sha256(self) -> 'Expression[str]':
        return _unary_op("sha256")(self)

    @property
    def sha384(self) -> 'Expression[str]':
        return _unary_op("sha384")(self)

    @property
    def sha512(self) -> 'Expression[str]':
        return _unary_op("sha512")(self)

    def sha2(self, hash_length: Union[int, 'Expression[int]']) -> 'Expression[str]':
        """
        Returns the hash for the given string expression using the SHA-2 family of hash
        functions (SHA-224, SHA-256, SHA-384, or SHA-512).

        :param hash_length: bit length of the result (either 224, 256, 384, or 512)
        :return: string or null if one of the arguments is null.

        .. seealso:: :py:attr:`~Expression.md5`, :py:attr:`~Expression.sha1`,
                     :py:attr:`~Expression.sha224`, :py:attr:`~Expression.sha256`,
                     :py:attr:`~Expression.sha384`, :py:attr:`~Expression.sha512`
        """
        return _binary_op("sha2")(self, hash_length)

    # ---------------------------- JSON functions -----------------------------

    def is_json(self, json_type: JsonType = None) -> 'Expression[bool]':
        """
        Determine whether a given string is valid JSON.

        Specifying the optional `json_type` argument puts a constraint on which type of JSON object
        is allowed. If the string is valid JSON, but not that type, `false` is returned. The default
        is `JsonType.VALUE`.

        Examples:
        ::

            >>> lit('1').is_json() # True
            >>> lit('[]').is_json() # True
            >>> lit('{}').is_json() # True

            >>> lit('"abc"').is_json() # True
            >>> lit('abc').is_json() # False
            >>> null_of(DataTypes.STRING()).is_json() # False

            >>> lit('1').is_json(JsonType.SCALAR) # True
            >>> lit('1').is_json(JsonType.ARRAY) # False
            >>> lit('1').is_json(JsonType.OBJECT) # False

            >>> lit('{}').is_json(JsonType.SCALAR) # False
            >>> lit('{}').is_json(JsonType.ARRAY) # False
            >>> lit('{}').is_json(JsonType.OBJECT) # True
        """
        if json_type is None:
            return _unary_op("isJson")(self)
        else:
            return _binary_op("isJson")(self, json_type._to_j_json_type())

    def json_exists(self, path: str, on_error: JsonExistsOnError = None) -> 'Expression[bool]':
        """
        Determines whether a JSON string satisfies a given search criterion.

        This follows the ISO/IEC TR 19075-6 specification for JSON support in SQL.

        Examples:
        ::

            >>> lit('{"a": true}').json_exists('$.a') # True
            >>> lit('{"a": true}').json_exists('$.b') # False
            >>> lit('{"a": [{ "b": 1 }]}').json_exists('$.a[0].b') # True

            >>> lit('{"a": true}').json_exists('strict $.b', JsonExistsOnError.TRUE) # True
            >>> lit('{"a": true}').json_exists('strict $.b', JsonExistsOnError.FALSE) # False
        """
        if on_error is None:
            return _binary_op("jsonExists")(self, path)
        else:
            return _ternary_op("jsonExists")(self, path, on_error._to_j_json_exists_on_error())

    def json_value(self,
                   path: str,
                   returning_type: DataType = DataTypes.STRING(),
                   on_empty: JsonValueOnEmptyOrError = JsonValueOnEmptyOrError.NULL,
                   default_on_empty: Any = None,
                   on_error: JsonValueOnEmptyOrError = JsonValueOnEmptyOrError.NULL,
                   default_on_error: Any = None) -> 'Expression':
        """
        Extracts a scalar from a JSON string.

        This method searches a JSON string for a given path expression and returns the value if the
        value at that path is scalar. Non-scalar values cannot be returned. By default, the value is
        returned as `DataTypes.STRING()`. Using `returningType` a different type can be chosen, with
        the following types being supported:

        * `STRING`
        * `BOOLEAN`
        * `TINYINT`
        * `SMALLINT`
        * `INT`
        * `BIGINT`
        * `FLOAT`
        * `DOUBLE`
        * `DECIMAL`

        For empty path expressions or errors a behavior can be defined to either return `null`,
        raise an error or return a defined default value instead.

        seealso:: :func:`~Expression.json_query`

        Examples:
        ::

            >>> lit('{"a": true}').json_value('$.a') # STRING: 'true'
            >>> lit('{"a.b": [0.998,0.996]}').json_value("$.['a.b'][0]", \
                    DataTypes.DOUBLE()) # DOUBLE: 0.998
            >>> lit('{"a": true}').json_value('$.a', DataTypes.BOOLEAN()) # BOOLEAN: True
            >>> lit('{"a": true}').json_value('lax $.b', \
                    JsonValueOnEmptyOrError.DEFAULT, False) # BOOLEAN: False
            >>> lit('{"a": true}').json_value('strict $.b', \
                    JsonValueOnEmptyOrError.NULL, None, \
                    JsonValueOnEmptyOrError.DEFAULT, False) # BOOLEAN: False
        """
        return _varargs_op("jsonValue")(self, path, _to_java_data_type(returning_type),
                                        on_empty._to_j_json_value_on_empty_or_error(),
                                        default_on_empty,
                                        on_error._to_j_json_value_on_empty_or_error(),
                                        default_on_error)

    def json_query(self, path: str, wrapping_behavior=JsonQueryWrapper.WITHOUT_ARRAY,
                   on_empty=JsonQueryOnEmptyOrError.NULL,
                   on_error=JsonQueryOnEmptyOrError.NULL) -> 'Expression':
        """
        Extracts JSON values from a JSON string.

        This follows the ISO/IEC TR 19075-6 specification for JSON support in SQL. The result is
        always returned as a `STRING`.

        The `wrapping_behavior` determines whether the extracted value should be wrapped into an
        array, and whether to do so unconditionally or only if the value itself isn't an array
        already.

        `on_empty` and `on_error` determine the behavior in case the path expression is empty, or in
        case an error was raised, respectively. By default, in both cases `null` is returned.
        Other choices are to use an empty array, an empty object, or to raise an error.

        seealso:: :func:`~Expression.json_value`

        Examples:
        ::

            >>> lit('{"a":{"b":1}}').json_query('$.a') # '{"b":1}'
            >>> lit('[1,2]').json_query('$') # '[1,2]'
            >>> null_of(DataTypes.STRING()).json_query('$') # None

            >>> lit('{}').json_query('$', JsonQueryWrapper.CONDITIONAL_ARRAY) # '[{}]'
            >>> lit('[1,2]').json_query('$', JsonQueryWrapper.CONDITIONAL_ARRAY) # '[1,2]'
            >>> lit('[1,2]').json_query('$', JsonQueryWrapper.UNCONDITIONAL_ARRAY) # '[[1,2]]'

            >>> lit(1).json_query('$') # null
            >>> lit(1).json_query('$', JsonQueryWrapper.CONDITIONAL_ARRAY) # '[1]'

            >>> lit('{}').json_query('lax $.invalid', JsonQueryWrapper.WITHOUT_ARRAY, \
                                     JsonQueryOnEmptyOrError.EMPTY_OBJECT, \
                                    JsonQueryOnEmptyOrError.NULL) # '{}'
            >>> lit('{}').json_query('strict $.invalid', JsonQueryWrapper.WITHOUT_ARRAY, \
                                     JsonQueryOnEmptyOrError.NULL, \
                                     JsonQueryOnEmptyOrError.EMPTY_ARRAY) # '[]'
        """
        return _varargs_op("jsonQuery")(self, path, wrapping_behavior._to_j_json_query_wrapper(),
                                        on_empty._to_j_json_query_on_error_or_empty(),
                                        on_error._to_j_json_query_on_error_or_empty())

    def json_quote(self) -> 'Expression':
        """
        Quotes a string as a JSON value by wrapping it with double quote characters,
        escaping interior quote and special characters
        ('"', '\', '/', 'b', 'f', 'n', 'r', 't'), and returning
        the result as a string. If the argument is NULL, the function returns NULL.
        """
        return _unary_op("jsonQuote")(self)

    def json_unquote(self) -> 'Expression':
        """
        Unquotes JSON value, unescapes escaped special characters
        ('"', '\', '/', 'b', 'f', 'n', 'r', 't', 'u' hex hex hex hex) and
        returns the result as a string.
        If the argument is NULL, returns NULL. If the value starts and ends with
        double quotes but is not a valid JSON string literal, an error occurs.
        """
        return _unary_op("jsonUnquote")(self)

    def parse_json(self, allow_duplicate_keys=None) -> 'Expression':
        """
        Parses a JSON string into a value of VARIANT type. If the JSON string is invalid,
        an error is thrown. To return None instead of an error, use
        :func:`~Expression.try_parse_json`.

        If there are duplicate keys in the input, allow_duplicate_keys controls whether the
        parser keeps the last occurrence of each duplicated key (True) or throws an error
        (False). The default value of allow_duplicate_keys is False.
        """
        if allow_duplicate_keys is None:
            return _unary_op("parseJson")(self)
        else:
            return _binary_op("parseJson")(self, allow_duplicate_keys)

    def try_parse_json(self, allow_duplicate_keys=None) -> 'Expression':
        """
        Parses a JSON string into a value of VARIANT type. If the JSON string is invalid,
        None is returned. To throw an error instead, use :func:`~Expression.parse_json`.

        If there are duplicate keys in the input, allow_duplicate_keys controls whether the
        parser keeps the last occurrence of each duplicated key (True) or returns
        None (False). The default value of allow_duplicate_keys is False.
        """
        if allow_duplicate_keys is None:
            return _unary_op("tryParseJson")(self)
        else:
            return _binary_op("tryParseJson")(self, allow_duplicate_keys)

    def parse_xml(self, force_array=None) -> 'Expression':
        """
        Parses an XML string into a value of VARIANT type. If the XML string is invalid,
        an error is thrown. To return None instead of an error, use
        :func:`~Expression.try_parse_xml`.

        If force_array is True, every child element, text, and position in a # field is stored
        as an array, even if it occurs only once. force_array can be a bool or a boolean
        expression, and its default value is False. A NULL value is treated as False.
        """
        if force_array is None:
            return _unary_op("parseXml")(self)
        else:
            return _binary_op("parseXml")(self, force_array)

    def try_parse_xml(self, force_array=None) -> 'Expression':
        """
        Parses an XML string into a value of VARIANT type. If the XML string is invalid,
        None is returned. To throw an error instead, use :func:`~Expression.parse_xml`.

        See :func:`~Expression.parse_xml` for the meaning of force_array.
        """
        if force_array is None:
            return _unary_op("tryParseXml")(self)
        else:
            return _binary_op("tryParseXml")(self, force_array)

    def variant_get(self, path, return_type: DataType = None) -> 'Expression':
        """
        Returns the value of a VARIANT at a path, cast to return_type. Without return_type, the
        value is returned as a VARIANT. If the VARIANT or the path is NULL, or nothing is at the
        path, NULL is returned. A variant null at the path gives NULL, unless return_type is
        omitted or DataTypes.VARIANT(), which keeps it as a variant null. If the value cannot be
        cast to return_type, an error is thrown. To return NULL instead, use
        :func:`~Expression.try_variant_get`.

        Array indices in a path such as '$.items[0].qty' start at 0. See the SQL function
        VARIANT_GET for the path syntax.

        Example:
        ::

            >>> lit('{"a": {"b": 1}}').parse_json().variant_get('$.a.b', DataTypes.INT()) # 1
            >>> lit('{"a": 1}').parse_json().variant_get('$.b', DataTypes.INT()) # NULL
        """
        if return_type is None:
            return _binary_op("variantGet")(self, path)
        else:
            return _ternary_op("variantGet")(self, path, _to_java_data_type(return_type))

    def try_variant_get(self, path, return_type: DataType = None) -> 'Expression':
        """
        Returns the value of a VARIANT at a path, cast to return_type. Unlike
        :func:`~Expression.variant_get`, NULL is returned instead of an error if the value cannot
        be cast to return_type or a path that is not a literal is malformed.
        """
        if return_type is None:
            return _binary_op("tryVariantGet")(self, path)
        else:
            return _ternary_op("tryVariantGet")(self, path, _to_java_data_type(return_type))

    def xml_string(self) -> 'Expression[str]':
        """
        Converts a value of VARIANT type into an XML string. This is the inverse of
        :func:`~Expression.parse_xml`. If the variant has no XML representation, an error is
        thrown.
        """
        return _unary_op("xmlString")(self)

    def is_valid_variant(self) -> 'Expression[bool]':
        """
        Returns TRUE if a VARIANT follows the Parquet Variant encoding, and FALSE if it doesn't,
        such as when it is malformed. Returns NULL if the VARIANT is NULL. See the SQL function
        IS_VALID_VARIANT for what is checked.

        Example:
        ::

            >>> lit('{"a": [1, 2]}').parse_json().is_valid_variant() # TRUE
        """
        return _unary_op("isValidVariant")(self)

    def is_variant_null(self) -> 'Expression[bool]':
        """
        Returns TRUE if a VARIANT is a variant null, such as a JSON null, and FALSE otherwise.
        Returns NULL if the VARIANT is NULL, since a variant null is not a SQL NULL.

        Example:
        ::

            >>> lit('{"a": null}').parse_json().at('a').is_variant_null() # TRUE
        """
        return _unary_op("isVariantNull")(self)

    def variant_type(self) -> 'Expression[str]':
        """
        Returns how the top-level value of a VARIANT is stored, such as OBJECT, ARRAY, NULL or
        TINYINT. Returns NULL if the VARIANT is NULL. See the SQL function VARIANT_TYPE for all
        names.

        Example:
        ::

            >>> lit('[1, 2]').parse_json().variant_type() # 'ARRAY'
        """
        return _unary_op("variantType")(self)

    def variant_keys(self) -> 'Expression':
        """
        Returns the field names of a VARIANT object, in the order the object stores them, which is
        by name. Returns NULL if the VARIANT is NULL or not an object. See the SQL function
        VARIANT_KEYS for the order.

        Example:
        ::

            >>> lit('{"b": 1, "a": 2}').parse_json().variant_keys() # ['a', 'b']
        """
        return _unary_op("variantKeys")(self)

    def variant_exists(self, path) -> 'Expression[bool]':
        """
        Returns TRUE if a path points at a value in a VARIANT, even a variant null, and FALSE
        otherwise. Returns NULL if the VARIANT or the path is NULL. See the SQL function
        VARIANT_GET for the path syntax.

        Example:
        ::

            >>> lit('{"a": null}').parse_json().variant_exists('$.a') # TRUE
            >>> lit('{"a": null}').parse_json().variant_exists('$.b') # FALSE
        """
        return _binary_op("variantExists")(self, path)

    def json_length(self, path=None) -> 'Expression':
        """
        Returns the number of elements in a JSON document, or the length of the value at the
        specified path if one is provided.

        The input can be a JSON STRING or a VARIANT. Returns NULL if the argument is NULL,
        the json is invalid, or the path is empty, malformed or does not locate a value.

        The path must be a plain path literal such as '$.a.b'. A path carrying a
        'lax'/'strict' path mode prefix raises an error.

        The length is determined as follows:

        - Scalar values (number, string, boolean) have length 1.
        - Arrays have a length equal to the number of their elements.
        - Objects have a length equal to the number of their key-value pairs.

        When provided with a path that uses a wildcard and resolves to 2 or more paths,
        'json_length' resolves to NULL.

        json_length also supports input of the VARIANT type; you can pass the output of
        parse_json into json_length.

        Because a NULL result can mean several different things (the input is not valid
        JSON, the path does not match anything, or a wildcard path matched 2 or more
        nodes), it is recommended to pair json_length with a helper function so invalid
        input is handled explicitly rather than silently returning NULL:

        - Without a path, guard the call with is_json to separate malformed input from a
          real result.
        - With a path, use json_exists to tell "the path is absent" apart from "the path
          matched but was ambiguous / matched 2 or more nodes".

        ::

            # returns the length only for valid JSON, otherwise NULL means "invalid input"
            >>> lit("[1,2]").is_json().then(lit("[1,2]").json_length(), null_of(DataTypes.INT()))

            # path is present even when json_length is NULL due to a multi-match wildcard
            >>> lit("{}").json_exists("$.items[*]")
            >>> lit("{}").json_length("$.items[*]")

        Examples:
        ::

            >>> lit('{"1": "hello", "2": "bye bye"}').json_length() # 2
            >>> lit('[1,2,3,4,5]').json_length() # 5
            >>> lit('"hello"').json_length() # 1

            >>> lit('{"1": "hello", "2": "bye bye"}').json_length('$.1') # 1
            >>> lit('{"1": [1,2,3], "2": "bye bye"}').json_length('$.1') # 3
            >>> lit('[1,2,3,4,5]').json_length('$[3]') # 1

            >>> lit('[1,2,3,4,5]').json_length('$[7]') # NULL
            >>> lit('{"1": "bad", "2": "syntax here ->"').json_length('$.1') # NULL
            >>> lit('[1,2,3,4,5]').json_length('$.[') # NULL
        """
        if path is None:
            return _unary_op("jsonLength")(self)
        else:
            return _binary_op("jsonLength")(self, path)

    def json_type(self, path=None) -> 'Expression':
        """
        Returns a string value indicating the type of the input.

        Potential outputs are as following

        * `object`
        * `array`
        * `string`
        * `number`
        * `boolean`
        * `null`, for the JSON null literal

        Every number is reported as `number`, whatever its magnitude or precision.

        Returns None if the input is None or is not valid JSON.

        If `path` is given, the type is read at that location instead of the root. A path that
        does not resolve to exactly one value returns None.

        Examples:
        ::

            >>> lit('{"a": true}').json_type() # 'object'
            >>> lit('[1, 2]').json_type() # 'array'
            >>> lit('null').json_type() # 'null'
            >>> lit('"Hello, World!"').json_type() # 'string'
            >>> lit('"2015-01-01"').json_type() # 'string'
            >>> lit('66').json_type() # 'number'
            >>> lit('11.1').json_type() # 'number'
            >>> lit('68s').json_type() # None, not valid JSON
            >>> lit('{"a": [1, 2]}').json_type('$.a') # 'array'
        """
        if path is None:
            return _unary_op("jsonType")(self)
        else:
            return _binary_op("jsonType")(self, path)
    # ---------------------------- value modification functions -----------------------------

    def object_update(self, *kv) -> "Expression":
        """
        Updates existing fields in a structured object by providing key-value pairs.

        This function takes a structured object and updates specified fields with new values.
        The keys must be string literals that correspond to existing fields in the structured type.
        If a key does not exist in the input object, an exception will be thrown.

        The function expects alternating key-value pairs where keys are field names
        (non-null strings) and values are the new values for those fields.
        At least one key-value pair must be provided.
        The total number of arguments must be odd (object + pairs of key-value arguments).

        The result type is the same structured class, with the specified fields
        updated to their new values.

        Example:
        ::

            >>> # Update the 'name' field of a user object
            >>> user_obj.object_update("name", "Alice")
            >>> # Returns an updated user object with 'name' set to "Alice"
            >>>
            >>> # Update multiple fields
            >>> user_obj.object_update("name", "Alice", "age", 30)
            >>> # Returns an updated user object with 'name' set to "Alice" and 'age' set to 30

        The result type is the same structured type class, with the specified
        fields updated to their new values.

        :param kv: key-value pairs where even-indexed elements are field names
                   (strings) and odd-indexed elements are the new values for those
                   fields
        :return: expression representing the updated structured type with modified
                 field values
        """
        return _varargs_op("objectUpdate")(self, *kv)

    # ---------------------------- Bitmap functions -----------------------------

    def bitmap_and(self, bitmap2) -> 'Expression':
        """
        Computes the AND (intersection) of two bitmaps.

        If any of the inputs are null, the result is null.

        :param bitmap2: the bitmap to perform AND operation with
        :return: a BITMAP expression
        """
        return _binary_op("bitmapAnd")(self, bitmap2)

    def bitmap_andnot(self, bitmap2) -> 'Expression':
        """
        Computes the AND NOT (difference) of two bitmaps.

        If any of the inputs are null, the result is null.

        :param bitmap2: the bitmap to perform AND NOT operation with
        :return: a BITMAP expression
        """
        return _binary_op("bitmapAndnot")(self, bitmap2)

    def bitmap_and_agg(self):
        """
        Aggregates the AND (intersection) of multiple bitmaps.

        NOTE: The retraction variant of this function may have significant performance overhead
        with large bitmaps.

        :return: a BITMAP expression
        """
        return _unary_op("bitmapAndAgg")(self)

    def bitmap_and_cardinality_agg(self):
        """
        Aggregates the AND (intersection) of multiple bitmaps and returns its 64-bit cardinality.

        NOTE: The retraction variant of this function may have significant performance overhead
        with large bitmaps.

        :return: a BIGINT expression
        """
        return _unary_op("bitmapAndCardinalityAgg")(self)

    def bitmap_build(self) -> 'Expression':
        """
        Creates a bitmap from an array of 32-bit integers.

        If the input is null, the result is null.

        :return: a BITMAP expression
        """
        return _unary_op("bitmapBuild")(self)

    def bitmap_build_agg(self):
        """
        Aggregates 32-bit integers into a bitmap.

        :return: a BITMAP expression
        """
        return _unary_op("bitmapBuildAgg")(self)

    def bitmap_build_cardinality_agg(self):
        """
        Aggregates 32-bit integers into a bitmap and returns its 64-bit cardinality.

        :return: a BIGINT expression
        """
        return _unary_op("bitmapBuildCardinalityAgg")(self)

    def bitmap_cardinality(self) -> 'Expression':
        """
        Returns the cardinality of a bitmap.

        If the input is null, the result is null.

        :return: a BIGINT expression
        """
        return _unary_op("bitmapCardinality")(self)

    def bitmap_from_bytes(self) -> 'Expression':
        """
        Converts an array of bytes to a bitmap.

        Following the format defined in `32-bit RoaringBitmap format specification \
        <https://github.com/RoaringBitmap/RoaringFormatSpec>`_.

        If the input is null, the result is null.

        :return: a BITMAP expression
        """
        return _unary_op("bitmapFromBytes")(self)

    def bitmap_or(self, bitmap2) -> 'Expression':
        """
        Computes the OR (union) of two bitmaps.

        If any of the inputs are null, the result is null.

        :param bitmap2: the bitmap to perform OR operation with
        :return: a BITMAP expression
        """
        return _binary_op("bitmapOr")(self, bitmap2)

    def bitmap_or_agg(self):
        """
        Aggregates the OR (union) of multiple bitmaps.

        NOTE: The retraction variant of this function may have significant performance overhead
        with large bitmaps.

        :return: a BITMAP expression
        """
        return _unary_op("bitmapOrAgg")(self)

    def bitmap_or_cardinality_agg(self):
        """
        Aggregates the OR (union) of multiple bitmaps and returns its 64-bit cardinality.

        NOTE: The retraction variant of this function may have significant performance overhead
        with large bitmaps.

        :return: a BIGINT expression
        """
        return _unary_op("bitmapOrCardinalityAgg")(self)

    def bitmap_to_array(self) -> 'Expression':
        """
        Converts a bitmap to an array of 32-bit integers, the values are sorted by \
        :py:meth:`Integer.compareUnsigned`.

        If the input is null, the result is null.

        :return: an ARRAY<INT> expression
        """
        return _unary_op("bitmapToArray")(self)

    def bitmap_to_bytes(self) -> 'Expression':
        """
        Converts a bitmap to an array of bytes.

        Following the format defined in `32-bit RoaringBitmap format specification \
        <https://github.com/RoaringBitmap/RoaringFormatSpec>`_.

        If the input is null, the result is null.

        :return: a VARBINARY expression
        """
        return _unary_op("bitmapToBytes")(self)

    def bitmap_to_string(self) -> 'Expression':
        """
        Converts a bitmap to a string, the values are sorted by `Integer.compareUnsigned` in Java.
        The string will be truncated and end with "..." if it is too long.

        For example:

        - ``"{}"``, ``"{1,2,3,4,5}"``
        - Negative values (converted to unsigned): ``"{0,1,4294967294,4294967295}"``
        - String too long: ``"{1,2,3,...}"``

        If the input is null, the result is null.

        :return: a STRING expression
        """
        return _unary_op("bitmapToString")(self)

    def bitmap_xor(self, bitmap2) -> 'Expression':
        """
        Computes the XOR (symmetric difference) of two bitmaps.

        If any of the inputs are null, the result is null.

        :param bitmap2: the bitmap to perform XOR operation with
        :return: a BITMAP expression
        """
        return _binary_op("bitmapXor")(self, bitmap2)

    def bitmap_xor_agg(self):
        """
        Aggregates the XOR (symmetric difference) of multiple bitmaps.

        :return: a BITMAP expression
        """
        return _unary_op("bitmapXorAgg")(self)

    def bitmap_xor_cardinality_agg(self):
        """
        Aggregates the XOR (symmetric difference) of multiple bitmaps and returns its 64-bit
        cardinality.

        :return: a BIGINT expression
        """
        return _unary_op("bitmapXorCardinalityAgg")(self)


# add the docs
_make_math_log_doc()
_make_math_trigonometric_doc()
_make_aggregation_doc()
_make_string_doc()
_make_temporal_doc()
_make_time_doc()
_make_hash_doc()

# add the version docs
_add_version_doc()
