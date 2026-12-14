# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Translate DynamoDB expressions into parameterized PostgreSQL over a JSONB ``item`` column.

Only the subset the repository uses is accepted; anything else raises
:class:`ExpressionError` instead of being guessed at.

Conditions (key conditions, condition and filter expressions):
    ``=``, ``<>``, ``<``, ``<=``, ``>``, ``>=``, ``IN (...)``, ``AND``, ``OR``,
    ``NOT``, parentheses, ``attribute_exists``, ``attribute_not_exists``,
    ``begins_with``, ``contains`` and ``size``. Either side of a comparison may
    be the ``:value``.

Updates:
    ``SET`` (with ``if_not_exists`` and ``list_append``), ``REMOVE``, ``ADD``
    (number or set) and ``DELETE`` (set).

Paths are ``name`` or ``#alias`` segments joined by ``.``. Every value and path
segment is bound as a named ``%(pN)s`` parameter.

Items are stored as JSON with DynamoDB types kept: numbers decode to
``Decimal``, and sets and binaries are tagged as single-key objects
(``{"$SS": [...]}``, ``{"$NS": [...]}``, ``{"$BS": [...]}``, ``{"$B": "..."}``).
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from boto3.dynamodb.conditions import ConditionBase, ConditionExpressionBuilder
from boto3.dynamodb.types import Binary

_BINARY_TAG = "$B"
_STRING_SET_TAG = "$SS"
_NUMBER_SET_TAG = "$NS"
_BINARY_SET_TAG = "$BS"
_TAGS = frozenset((_BINARY_TAG, _STRING_SET_TAG, _NUMBER_SET_TAG, _BINARY_SET_TAG))

_COMPARATORS = frozenset(("=", "<>", "<", "<=", ">", ">="))
_FLIPPED = {"=": "=", "<>": "<>", "<": ">", ">": "<", "<=": ">=", ">=": "<="}
_UPDATE_CLAUSES = frozenset(("SET", "REMOVE", "ADD", "DELETE"))

_TOKEN = re.compile(
    r"\s*(?:(?P<name>#[A-Za-z0-9_]+)|(?P<value>:[A-Za-z0-9_]+)|(?P<ident>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<op><>|<=|>=|=|<|>)|(?P<punct>[(),.])|(?P<bad>\S))"
)


class ExpressionError(ValueError):
    """The expression is malformed or uses syntax outside the supported subset."""


# ── JSONB value encoding ────────────────────────────────────────────────────


def to_json(value: Any) -> str:
    """Serialize a DynamoDB-typed Python value to JSON text, keeping sets, binaries and exact numbers.

    Raises:
        TypeError: For floats (DynamoDB rejects them too) and unsupported types.
        ValueError: For empty sets, non-finite numbers, or a map shaped like a type tag.
    """
    if value is None or isinstance(value, bool):
        return json.dumps(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"number {value} cannot be stored")
        return str(value)
    if isinstance(value, float):
        raise TypeError("Float types are not supported. Use Decimal types instead.")
    if isinstance(value, bytes | bytearray | Binary):
        return f'{{"{_BINARY_TAG}":{json.dumps(_b64(value))}}}'
    if isinstance(value, set | frozenset):
        return _set_to_json(value)
    if isinstance(value, Mapping):
        if len(value) == 1 and next(iter(value)) in _TAGS:
            raise ValueError(f"map key {next(iter(value))!r} is reserved for the type encoding")
        return "{" + ",".join(f"{_key_json(k)}:{to_json(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list | tuple):
        return "[" + ",".join(to_json(v) for v in value) + "]"
    raise TypeError(f"unsupported attribute value type {type(value).__name__}")


def from_json(text: str) -> Any:
    """Decode JSON text written by :func:`to_json` back into DynamoDB-typed Python values."""
    return json.loads(text, parse_float=Decimal, parse_int=Decimal, object_hook=_decode_object)


def _key_json(key: object) -> str:
    if not isinstance(key, str):
        raise TypeError(f"map keys must be strings, got {type(key).__name__}")
    return json.dumps(key, ensure_ascii=False)


def _b64(value: bytes | bytearray | Binary) -> str:
    return base64.b64encode(bytes(value)).decode("ascii")  # type: ignore[arg-type]  # stubs type Binary.__bytes__ as str


def _is_number(value: object) -> bool:
    return isinstance(value, int | Decimal) and not isinstance(value, bool)


def _set_tag(members: set[Any] | frozenset[Any]) -> str:
    if not members:
        raise ValueError("an empty set cannot be stored")
    if all(isinstance(m, str) for m in members):
        return _STRING_SET_TAG
    if all(_is_number(m) for m in members):
        return _NUMBER_SET_TAG
    if all(isinstance(m, bytes | bytearray | Binary) for m in members):
        return _BINARY_SET_TAG
    raise TypeError("a set must hold only strings, only numbers, or only binaries")


def _set_members_json(members: set[Any] | frozenset[Any]) -> str:
    tag = _set_tag(members)
    if tag == _STRING_SET_TAG:
        ordered: list[Any] = sorted(members)
    elif tag == _NUMBER_SET_TAG:
        ordered = sorted(members, key=Decimal)
    else:
        ordered = sorted(_b64(m) for m in members)
    return "[" + ",".join(to_json(m) for m in ordered) + "]"


def _set_to_json(members: set[Any] | frozenset[Any]) -> str:
    return f'{{"{_set_tag(members)}":{_set_members_json(members)}}}'


def _decode_object(obj: dict[str, Any]) -> Any:
    if len(obj) == 1:
        ((tag, payload),) = obj.items()
        if tag in (_STRING_SET_TAG, _NUMBER_SET_TAG):
            return set(payload)
        if tag == _BINARY_SET_TAG:
            return {Binary(base64.b64decode(p)) for p in payload}
        if tag == _BINARY_TAG:
            return Binary(base64.b64decode(payload))
    return obj


# ── Parameters ──────────────────────────────────────────────────────────────


@dataclass
class SqlParams:
    """Named parameters shared by every fragment of one SQL statement."""

    values: dict[str, Any] = field(default_factory=dict)
    _memo: dict[tuple[str, Any], str] = field(default_factory=dict)

    def bind(self, value: Any, *, cast: str = "", memo: Any = None) -> str:
        """Bind *value* and return its placeholder; equal *memo* keys reuse one parameter."""
        key = (cast, memo)
        if memo is not None and key in self._memo:
            return self._memo[key]
        name = f"p{len(self.values)}"
        self.values[name] = value
        placeholder = f"%({name})s{cast}"
        if memo is not None:
            self._memo[key] = placeholder
        return placeholder


def condition_object_to_expression(
    condition: ConditionBase, *, is_key_condition: bool = False
) -> tuple[str, dict[str, str], dict[str, Any]]:
    """Render a boto3 ``Key``/``Attr`` condition as ``(expression, names, values)``."""
    built = ConditionExpressionBuilder().build_expression(condition, is_key_condition=is_key_condition)
    return built.condition_expression, built.attribute_name_placeholders, built.attribute_value_placeholders


# ── Parsing ─────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class _Path:
    parts: tuple[str, ...]


@dataclass(frozen=True)
class _Value:
    token: str
    value: Any


@dataclass(frozen=True)
class _Size:
    path: _Path


_Operand = _Path | _Value | _Size


def _tokenize(expression: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    for match in _TOKEN.finditer(expression):
        kind = match.lastgroup
        if kind is None:
            continue
        text = match.group(kind)
        if kind == "bad":
            raise ExpressionError(f"unsupported syntax {text!r} in expression {expression!r}")
        tokens.append((kind, text))
    if not tokens:
        raise ExpressionError("expression is empty")
    return tokens


class _Parser:
    def __init__(self, expression: str, names: Mapping[str, str], values: Mapping[str, Any]) -> None:
        self._expression = expression
        self._tokens = _tokenize(expression)
        self._pos = 0
        self._names = names
        self._values = values

    def error(self, message: str) -> ExpressionError:
        return ExpressionError(f"{message} in expression {self._expression!r}")

    def peek(self, offset: int = 0) -> tuple[str, str] | None:
        index = self._pos + offset
        return self._tokens[index] if index < len(self._tokens) else None

    def done(self) -> bool:
        return self._pos >= len(self._tokens)

    def next(self) -> tuple[str, str]:
        token = self.peek()
        if token is None:
            raise self.error("unexpected end")
        self._pos += 1
        return token

    def accept_keyword(self, keyword: str) -> bool:
        token = self.peek()
        if token is not None and token[0] == "ident" and token[1].upper() == keyword:
            self._pos += 1
            return True
        return False

    def accept_punct(self, char: str) -> bool:
        if self.peek() == ("punct", char):
            self._pos += 1
            return True
        return False

    def expect_punct(self, char: str) -> None:
        if not self.accept_punct(char):
            raise self.error(f"expected {char!r}")

    def function_name(self) -> str | None:
        token = self.peek()
        if token is not None and token[0] == "ident" and self.peek(1) == ("punct", "("):
            return token[1]
        return None

    def path(self) -> _Path:
        parts = [self._segment()]
        while self.accept_punct("."):
            parts.append(self._segment())
        return _Path(tuple(parts))

    def _segment(self) -> str:
        kind, text = self.next()
        if kind == "ident":
            return text
        if kind == "name":
            if text not in self._names:
                raise self.error(f"attribute name placeholder {text} is not defined")
            return self._names[text]
        raise self.error(f"expected an attribute path, got {text!r}")

    def value(self) -> _Value:
        kind, text = self.next()
        if kind != "value":
            raise self.error(f"expected a :value placeholder, got {text!r}")
        if text not in self._values:
            raise self.error(f"value placeholder {text} is not defined")
        return _Value(text, self._values[text])


class _Compiler:
    def __init__(
        self,
        parser: _Parser,
        params: SqlParams,
        doc: str,
        key_columns: Mapping[str, str] | None = None,
    ) -> None:
        self._p = parser
        self._params = params
        self._doc = doc
        self._key_columns = key_columns or {}

    # Shared SQL builders.

    def json_at(self, path: _Path) -> str:
        return f"({self._doc} #> {self._path_param(path)})"

    def text_at(self, path: _Path) -> str:
        return f"({self._doc} #>> {self._path_param(path)})"

    def _path_param(self, path: _Path) -> str:
        return self._params.bind(list(path.parts), cast="::text[]", memo=path.parts)

    def json_value(self, value: _Value) -> str:
        return self._params.bind(to_json(value.value), cast="::jsonb", memo=value.token)

    def raw_value(self, value: _Value, cast: str = "") -> str:
        return self._params.bind(value.value, cast=cast, memo=value.token)

    def key_column(self, path: _Path) -> str | None:
        return self._key_columns.get(path.parts[0]) if len(path.parts) == 1 else None

    # Conditions.

    def condition(self) -> str:
        sql = self._or()
        if not self._p.done():
            raise self._p.error(f"unexpected {self._p.next()[1]!r}")
        return sql

    def _or(self) -> str:
        parts = [self._and()]
        while self._p.accept_keyword("OR"):
            parts.append(self._and())
        return parts[0] if len(parts) == 1 else "(" + " OR ".join(parts) + ")"

    def _and(self) -> str:
        parts = [self._not()]
        while self._p.accept_keyword("AND"):
            parts.append(self._not())
        return parts[0] if len(parts) == 1 else "(" + " AND ".join(parts) + ")"

    def _not(self) -> str:
        if self._p.accept_keyword("NOT"):
            return f"(NOT {self._not()})"
        return self._primary()

    def _primary(self) -> str:
        if self._p.accept_punct("("):
            inner = self._or()
            self._p.expect_punct(")")
            return inner
        function = self._p.function_name()
        if function in ("attribute_exists", "attribute_not_exists", "begins_with", "contains"):
            return self._predicate(function)
        left = self._operand()
        if self._p.accept_keyword("IN"):
            return self._in(left)
        if self._p.accept_keyword("BETWEEN"):
            raise self._p.error("BETWEEN is not supported")
        kind, op = self._p.next()
        if kind != "op":
            raise self._p.error(f"expected a comparator, got {op!r}")
        return self._compare(left, op, self._operand())

    def _operand(self) -> _Operand:
        function = self._p.function_name()
        if function == "size":
            self._p.next()
            self._p.expect_punct("(")
            path = self._p.path()
            self._p.expect_punct(")")
            return _Size(path)
        if function is not None:
            raise self._p.error(f"function {function}() is not supported here")
        token = self._p.peek()
        if token is not None and token[0] == "value":
            return self._p.value()
        return self._p.path()

    def _predicate(self, function: str) -> str:
        self._p.next()
        self._p.expect_punct("(")
        path = self._p.path()
        if function in ("attribute_exists", "attribute_not_exists"):
            self._p.expect_punct(")")
            return f"({self.json_at(path)} IS {'NOT ' if function == 'attribute_exists' else ''}NULL)"
        self._p.expect_punct(",")
        value = self._p.value()
        self._p.expect_punct(")")
        if function == "begins_with":
            return self._begins_with(path, value)
        return self._contains(path, value)

    def _begins_with(self, path: _Path, value: _Value) -> str:
        if not isinstance(value.value, str):
            raise self._p.error("begins_with needs a string operand")
        column = self.key_column(path)
        if column is not None:
            pattern = re.sub(r"([\\%_])", r"\\\1", value.value) + "%"
            return f"({column} LIKE {self._params.bind(pattern, memo=('like', value.token))})"
        x = self.json_at(path)
        return (
            f"coalesce(CASE WHEN jsonb_typeof({x}) = 'string' "
            f"THEN starts_with({self.text_at(path)}, {self.raw_value(value)}) END, false)"
        )

    def _contains(self, path: _Path, value: _Value) -> str:
        x = self.json_at(path)
        v = self.json_value(value)
        string_case = ""
        if isinstance(value.value, str):
            string_case = f"WHEN 'string' THEN strpos({self.text_at(path)}, {self.raw_value(value)}) > 0 "
        return (
            f"coalesce(CASE jsonb_typeof({x}) {string_case}"
            f"WHEN 'array' THEN {x} @> jsonb_build_array({v}) "
            f"WHEN 'object' THEN {_set_members(x)} @> jsonb_build_array({v}) END, false)"
        )

    def _in(self, left: _Operand) -> str:
        if not isinstance(left, _Path):
            raise self._p.error("IN needs an attribute path on the left")
        self._p.expect_punct("(")
        candidates = [self._p.value()]
        while self._p.accept_punct(","):
            candidates.append(self._p.value())
        self._p.expect_punct(")")
        column = self.key_column(left)
        if column is not None and all(isinstance(c.value, str) for c in candidates):
            return f"coalesce({column} IN ({', '.join(self.raw_value(c) for c in candidates)}), false)"
        return f"coalesce({self.json_at(left)} IN ({', '.join(self.json_value(c) for c in candidates)}), false)"

    def _compare(self, left: _Operand, op: str, right: _Operand) -> str:
        if isinstance(left, _Value) and not isinstance(right, _Value):
            left, right, op = right, left, _FLIPPED[op]
        if isinstance(left, _Size):
            if not (isinstance(right, _Value) and _is_number(right.value)):
                raise self._p.error("size() can only be compared with a number value")
            return f"coalesce({_size(self.json_at(left.path))} {op} {self.raw_value(right, '::numeric')}, false)"
        if isinstance(left, _Path) and isinstance(right, _Path):
            if op not in ("=", "<>"):
                raise self._p.error(f"{op} between two attributes is not supported")
            return _equality(self.json_at(left), op, self.json_at(right))
        if isinstance(left, _Path) and isinstance(right, _Value):
            return self._compare_value(left, op, right)
        raise self._p.error("a comparison needs an attribute on at least one side")

    def _compare_value(self, path: _Path, op: str, value: _Value) -> str:
        column = self.key_column(path)
        if column is not None and isinstance(value.value, str):
            if op in ("=", "<>"):
                return _equality(column, op, self.raw_value(value))
            return f"coalesce({column} {op} {self.raw_value(value)}, false)"
        if op in ("=", "<>"):
            return _equality(self.json_at(path), op, self.json_value(value))
        x = self.json_at(path)
        if isinstance(value.value, str):
            typed, cast, rhs = "string", ' COLLATE "C"', self.raw_value(value)
        elif _is_number(value.value):
            typed, cast, rhs = "number", "::numeric", self.raw_value(value, "::numeric")
        else:
            raise self._p.error(f"{op} needs a string or number operand")
        return (
            f"coalesce(CASE WHEN jsonb_typeof({x}) = '{typed}' THEN {self.text_at(path)}{cast} {op} {rhs} END, false)"
        )

    # Updates.

    def update(self) -> str:
        result = self._doc
        seen: set[str] = set()
        while not self._p.done():
            kind, text = self._p.next()
            clause = text.upper()
            if kind != "ident" or clause not in _UPDATE_CLAUSES:
                raise self._p.error(f"expected SET, REMOVE, ADD or DELETE, got {text!r}")
            if clause in seen:
                raise self._p.error(f"{clause} appears twice")
            seen.add(clause)
            result = self._action(clause, result)
            while self._p.accept_punct(","):
                result = self._action(clause, result)
        return result

    def _action(self, clause: str, result: str) -> str:
        path = self._p.path()
        target = self._path_param(path)
        if clause == "REMOVE":
            return f"({result} #- {target})"
        if clause == "SET":
            kind, op = self._p.next()
            if (kind, op) != ("op", "="):
                raise self._p.error(f"expected '=' after the SET path, got {op!r}")
            return f"jsonb_set({result}, {target}, {self._set_operand()}, true)"
        value = self._p.value()
        current = self.json_at(path)
        if clause == "ADD" and _is_number(value.value):
            added = f"to_jsonb(coalesce({self.text_at(path)}::numeric, 0) + {self.raw_value(value, '::numeric')})"
            return f"jsonb_set({result}, {target}, {added}, true)"
        if not isinstance(value.value, set | frozenset):
            raise self._p.error(f"{clause} needs a {'number or ' if clause == 'ADD' else ''}set value")
        tag = _set_tag(value.value)
        members = self._params.bind(_set_members_json(value.value), cast="::jsonb", memo=("members", value.token))
        existing = (
            f"CASE WHEN {current} IS NULL THEN '[]'::jsonb WHEN jsonb_typeof({current}) <> 'object' THEN NULL "
            f"WHEN {current} - '{tag}' = '{{}}'::jsonb THEN {current} -> '{tag}' END"
        )
        if clause == "ADD":
            union = (
                f"CASE WHEN {existing} IS NOT NULL THEN "
                f"(SELECT jsonb_build_object('{tag}', jsonb_agg(DISTINCT e ORDER BY e)) "
                f"FROM jsonb_array_elements({existing} || {members}) AS e) END"
            )
            return f"jsonb_set({result}, {target}, {union}, true)"
        remaining = (
            f"(SELECT jsonb_agg(e ORDER BY e) FROM jsonb_array_elements({existing}) AS e "
            f"WHERE NOT {members} @> jsonb_build_array(e))"
        )
        kept = f"CASE WHEN {remaining} IS NOT NULL THEN jsonb_build_object('{tag}', {remaining}) END"
        return f"jsonb_set_lax({result}, {target}, {kept}, true, 'delete_key')"

    def _set_operand(self) -> str:
        function = self._p.function_name()
        if function in ("if_not_exists", "list_append"):
            self._p.next()
            self._p.expect_punct("(")
            if function == "if_not_exists":
                path = self._p.path()
                self._p.expect_punct(",")
                fallback = self._set_operand()
                self._p.expect_punct(")")
                return f"coalesce({self.json_at(path)}, {fallback})"
            first = self._set_operand()
            self._p.expect_punct(",")
            second = self._set_operand()
            self._p.expect_punct(")")
            return (
                f"CASE WHEN jsonb_typeof({first}) = 'array' AND jsonb_typeof({second}) = 'array' "
                f"THEN {first} || {second} END"
            )
        if function is not None:
            raise self._p.error(f"function {function}() is not supported in SET")
        token = self._p.peek()
        if token is not None and token[0] == "value":
            return self.json_value(self._p.value())
        return self.json_at(self._p.path())


def _equality(left: str, op: str, right: str) -> str:
    return f"coalesce({left} = {right}, false)" if op == "=" else f"({left} IS DISTINCT FROM {right})"


def _set_members(x: str) -> str:
    return (
        f"CASE WHEN {x} - '{_STRING_SET_TAG}' - '{_NUMBER_SET_TAG}' - '{_BINARY_SET_TAG}' = '{{}}'::jsonb "
        f"THEN coalesce({x} -> '{_STRING_SET_TAG}', {x} -> '{_NUMBER_SET_TAG}', {x} -> '{_BINARY_SET_TAG}') END"
    )


def _size(x: str) -> str:
    return (
        f"CASE jsonb_typeof({x}) WHEN 'string' THEN char_length({x} #>> '{{}}') "
        f"WHEN 'array' THEN jsonb_array_length({x}) "
        f"WHEN 'object' THEN coalesce(jsonb_array_length({_set_members(x)}), "
        f"CASE WHEN {x} - '{_BINARY_TAG}' = '{{}}'::jsonb AND {x} ? '{_BINARY_TAG}' "
        f"THEN length(decode({x} ->> '{_BINARY_TAG}', 'base64')) END, "
        f"(SELECT count(*)::int FROM jsonb_object_keys({x}))) END"
    )


# ── Public API ──────────────────────────────────────────────────────────────


def translate_condition(
    expression: str,
    *,
    params: SqlParams,
    names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
    doc: str = "item",
    key_columns: Mapping[str, str] | None = None,
) -> str:
    """Translate a key condition, condition or filter expression into a boolean SQL expression.

    Args:
        expression: The DynamoDB expression.
        params: Collects the bound parameters.
        names: ``ExpressionAttributeNames``.
        values: ``ExpressionAttributeValues`` (high-level Python values).
        doc: SQL expression of the JSONB document the paths read from.
        key_columns: Attribute name → indexed SQL text expression, used for string
            comparisons and ``begins_with`` on key attributes so indexes apply.

    Raises:
        ExpressionError: If the expression is malformed or outside the supported subset.
    """
    return _Compiler(_Parser(expression, names or {}, values or {}), params, doc, key_columns).condition()


def translate_update(
    expression: str,
    *,
    params: SqlParams,
    names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
    doc: str = "item",
) -> str:
    """Translate an update expression into a SQL expression yielding the updated JSONB document.

    Operands read *doc* as it was before the update, as DynamoDB does. A result of
    ``NULL`` means the update is invalid for the item (for example ``list_append``
    on a non-list), so a ``NOT NULL`` column rejects it.

    Raises:
        ExpressionError: If the expression is malformed or outside the supported subset.
    """
    return _Compiler(_Parser(expression, names or {}, values or {}), params, doc).update()
