# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from decimal import Decimal
from typing import Any

import pytest
from boto3.dynamodb.conditions import Attr, Key
from boto3.dynamodb.types import Binary
from coa_common.constants import RUN_FENCE_CONDITION, RUN_FENCE_NAMES
from coa_common.dao.ddb_expr import (
    ExpressionError,
    SqlParams,
    condition_object_to_expression,
    from_json,
    to_json,
    translate_condition,
    translate_update,
)

pytestmark = pytest.mark.unit

P0 = "(item #> %(p0)s::text[])"
T0 = "(item #>> %(p0)s::text[])"


def _cond(expr: str, names: dict[str, str] | None = None, values: dict[str, Any] | None = None, **kw: Any):
    params = SqlParams()
    return translate_condition(expr, params=params, names=names, values=values, **kw), params.values


def _update(expr: str, names: dict[str, str] | None = None, values: dict[str, Any] | None = None):
    params = SqlParams()
    return translate_update(expr, params=params, names=names, values=values, doc="cur.item"), params.values


# ── Exact SQL per form ──────────────────────────────────────────────────────

CONDITION_CASES = [
    pytest.param("attribute_exists(PK)", None, None, f"({P0} IS NOT NULL)", {"p0": ["PK"]}, id="attribute_exists"),
    pytest.param(
        "attribute_not_exists(#g)",
        {"#g": "ingestionGeneration"},
        None,
        f"({P0} IS NULL)",
        {"p0": ["ingestionGeneration"]},
        id="attribute_not_exists-alias",
    ),
    pytest.param(
        "#s = :v",
        {"#s": "status"},
        {":v": "ACTIVE"},
        f"coalesce({P0} = %(p1)s::jsonb, false)",
        {"p0": ["status"], "p1": '"ACTIVE"'},
        id="equals",
    ),
    pytest.param(
        "#st <> :deleting",
        {"#st": "status"},
        {":deleting": "DELETING"},
        f"({P0} IS DISTINCT FROM %(p1)s::jsonb)",
        {"p0": ["status"], "p1": '"DELETING"'},
        id="not-equals",
    ),
    pytest.param(
        "lockedAt < :stale",
        None,
        {":stale": 100},
        f"coalesce(CASE WHEN jsonb_typeof({P0}) = 'number' THEN {T0}::numeric < %(p1)s::numeric END, false)",
        {"p0": ["lockedAt"], "p1": 100},
        id="less-than-number",
    ),
    pytest.param(
        "revision <= :rev",
        None,
        {":rev": "r9"},
        f"coalesce(CASE WHEN jsonb_typeof({P0}) = 'string' THEN {T0} COLLATE \"C\" <= %(p1)s END, false)",
        {"p0": ["revision"], "p1": "r9"},
        id="less-equal-string",
    ),
    pytest.param(
        ":end <= #total",
        {"#total": "total"},
        {":end": Decimal(5)},
        f"coalesce(CASE WHEN jsonb_typeof({P0}) = 'number' THEN {T0}::numeric >= %(p1)s::numeric END, false)",
        {"p0": ["total"], "p1": Decimal(5)},
        id="value-on-left-flips",
    ),
    pytest.param(
        "#plan.#off = :o",
        {"#plan": "plan", "#off": "offset"},
        {":o": 3},
        f"coalesce({P0} = %(p1)s::jsonb, false)",
        {"p0": ["plan", "offset"], "p1": "3"},
        id="nested-path",
    ),
    pytest.param(
        "#s IN (:a, :b)",
        {"#s": "status"},
        {":a": "A", ":b": "B"},
        f"coalesce({P0} IN (%(p1)s::jsonb, %(p2)s::jsonb), false)",
        {"p0": ["status"], "p1": '"A"', "p2": '"B"'},
        id="in",
    ),
    pytest.param(
        "begins_with(SK, :p)",
        None,
        {":p": "SRC#"},
        f"coalesce(CASE WHEN jsonb_typeof({P0}) = 'string' THEN starts_with({T0}, %(p1)s) END, false)",
        {"p0": ["SK"], "p1": "SRC#"},
        id="begins_with",
    ),
    pytest.param(
        "contains(domain_tags, :dt)",
        None,
        {":dt": "finance"},
        f"coalesce(CASE jsonb_typeof({P0}) WHEN 'string' THEN strpos({T0}, %(p2)s) > 0 "
        f"WHEN 'array' THEN {P0} @> jsonb_build_array(%(p1)s::jsonb) "
        f"WHEN 'object' THEN CASE WHEN {P0} - '$SS' - '$NS' - '$BS' = '{{}}'::jsonb "
        f"THEN coalesce({P0} -> '$SS', {P0} -> '$NS', {P0} -> '$BS') END "
        "@> jsonb_build_array(%(p1)s::jsonb) END, false)",
        {"p0": ["domain_tags"], "p1": '"finance"', "p2": "finance"},
        id="contains",
    ),
    pytest.param(
        "a = :x AND (b = :x OR NOT c = :x)",
        None,
        {":x": True},
        "(coalesce((item #> %(p0)s::text[]) = %(p1)s::jsonb, false) AND "
        "(coalesce((item #> %(p2)s::text[]) = %(p1)s::jsonb, false) OR "
        "(NOT coalesce((item #> %(p3)s::text[]) = %(p1)s::jsonb, false))))",
        {"p0": ["a"], "p1": "true", "p2": ["b"], "p3": ["c"]},
        id="and-or-not-parens-reuse-param",
    ),
    pytest.param(
        "#a = #b",
        {"#a": "x", "#b": "y"},
        None,
        "coalesce((item #> %(p0)s::text[]) = (item #> %(p1)s::text[]), false)",
        {"p0": ["x"], "p1": ["y"]},
        id="path-equals-path",
    ),
]


@pytest.mark.parametrize(("expr", "names", "values", "sql", "params"), CONDITION_CASES)
def test_condition_sql(expr: str, names: Any, values: Any, sql: str, params: dict[str, Any]) -> None:
    assert _cond(expr, names, values) == (sql, params)


KEY_COLUMNS = {"PK": "t.pk", "SK": "t.sk"}

KEY_CASES = [
    pytest.param("PK = :pk", {":pk": "NS#1"}, "coalesce(t.pk = %(p0)s, false)", {"p0": "NS#1"}, id="pk-equals"),
    pytest.param(
        "PK = :pk AND begins_with(SK, :prefix)",
        {":pk": "NS#1", ":prefix": "SRC#50%_\\"},
        "(coalesce(t.pk = %(p0)s, false) AND (t.sk LIKE %(p1)s))",
        {"p0": "NS#1", "p1": "SRC#50\\%\\_\\\\%"},
        id="begins_with-escapes-like",
    ),
    pytest.param(
        "PK = :pk AND SK > :after",
        {":pk": "a", ":after": "b"},
        "(coalesce(t.pk = %(p0)s, false) AND coalesce(t.sk > %(p1)s, false))",
        {"p0": "a", "p1": "b"},
        id="sk-range",
    ),
    pytest.param(
        "PK IN (:a, :b)",
        {":a": "x", ":b": "y"},
        "coalesce(t.pk IN (%(p0)s, %(p1)s), false)",
        {"p0": "x", "p1": "y"},
        id="pk-in",
    ),
]


@pytest.mark.parametrize(("expr", "values", "sql", "params"), KEY_CASES)
def test_key_columns_use_indexed_expressions(expr: str, values: Any, sql: str, params: dict[str, Any]) -> None:
    assert _cond(expr, None, values, key_columns=KEY_COLUMNS) == (sql, params)


def test_size_compares_numerically() -> None:
    sql, params = _cond("size(#a) < :n", {"#a": "activeExecutions"}, {":n": 5})
    assert sql.startswith(f"coalesce(CASE jsonb_typeof({P0}) WHEN 'string' THEN char_length(")
    assert sql.endswith("END < %(p1)s::numeric, false)")
    assert params == {"p0": ["activeExecutions"], "p1": 5}


UPDATE_CASES = [
    pytest.param(
        "SET #a0 = :v0, #a1 = :v1",
        {"#a0": "status", "#a1": "updatedAt"},
        {":v0": "OK", ":v1": "now"},
        "jsonb_set(jsonb_set(cur.item, %(p0)s::text[], %(p1)s::jsonb, true), %(p2)s::text[], %(p3)s::jsonb, true)",
        {"p0": ["status"], "p1": '"OK"', "p2": ["updatedAt"], "p3": '"now"'},
        id="set",
    ),
    pytest.param(
        "SET #turns.#t.last_seq = :s",
        {"#turns": "turns", "#t": "t-1"},
        {":s": 2},
        "jsonb_set(cur.item, %(p0)s::text[], %(p1)s::jsonb, true)",
        {"p0": ["turns", "t-1", "last_seq"], "p1": "2"},
        id="set-nested",
    ),
    pytest.param(
        "SET a = b",
        None,
        None,
        "jsonb_set(cur.item, %(p0)s::text[], (cur.item #> %(p1)s::text[]), true)",
        {"p0": ["a"], "p1": ["b"]},
        id="set-from-path",
    ),
    pytest.param(
        "SET #c = if_not_exists(#c, :none)",
        {"#c": "cancel"},
        {":none": "NONE"},
        "jsonb_set(cur.item, %(p0)s::text[], coalesce((cur.item #> %(p0)s::text[]), %(p1)s::jsonb), true)",
        {"p0": ["cancel"], "p1": '"NONE"'},
        id="if_not_exists",
    ),
    pytest.param(
        "SET #e = list_append(if_not_exists(#e, :empty), :new)",
        {"#e": "errors"},
        {":empty": [], ":new": ["x"]},
        "jsonb_set(cur.item, %(p0)s::text[], CASE WHEN "
        "jsonb_typeof(coalesce((cur.item #> %(p0)s::text[]), %(p1)s::jsonb)) = 'array' "
        "AND jsonb_typeof(%(p2)s::jsonb) = 'array' "
        "THEN coalesce((cur.item #> %(p0)s::text[]), %(p1)s::jsonb) || %(p2)s::jsonb END, true)",
        {"p0": ["errors"], "p1": "[]", "p2": '["x"]'},
        id="list_append",
    ),
    pytest.param(
        "REMOVE #r0, superseded.#g",
        {"#r0": "errorMessage", "#g": "g1"},
        None,
        "((cur.item #- %(p0)s::text[]) #- %(p1)s::text[])",
        {"p0": ["errorMessage"], "p1": ["superseded", "g1"]},
        id="remove",
    ),
    pytest.param(
        "ADD #attr :inc",
        {"#attr": "count"},
        {":inc": 2},
        "jsonb_set(cur.item, %(p0)s::text[], to_jsonb(coalesce((cur.item #>> %(p0)s::text[])::numeric, 0) "
        "+ %(p1)s::numeric), true)",
        {"p0": ["count"], "p1": 2},
        id="add-number",
    ),
]


@pytest.mark.parametrize(("expr", "names", "values", "sql", "params"), UPDATE_CASES)
def test_update_sql(expr: str, names: Any, values: Any, sql: str, params: dict[str, Any]) -> None:
    assert _update(expr, names, values) == (sql, params)


def test_add_and_delete_sets() -> None:
    sql, params = _update(
        "ADD #s :add DELETE #d :del", {"#s": "graphs", "#d": "active"}, {":add": {"b", "a"}, ":del": {"x"}}
    )
    assert sql.startswith("jsonb_set_lax(jsonb_set(cur.item, %(p0)s::text[], CASE WHEN CASE WHEN")
    assert "jsonb_build_object('$SS', jsonb_agg(DISTINCT e ORDER BY e))" in sql
    assert sql.endswith("'delete_key')")
    assert params == {"p0": ["graphs"], "p1": '["a","b"]', "p2": ["active"], "p3": '["x"]'}


def test_number_set_tag() -> None:
    sql, params = _update("ADD #s :n", {"#s": "offsets"}, {":n": {Decimal(2), 1}})
    assert "'$NS'" in sql
    assert params["p1"] == "[1,2]"


# ── Every expression form found in the repository ───────────────────────────

REPO_CONDITIONS: list[tuple[str, dict[str, str], dict[str, Any]]] = [
    ("attribute_exists(PK)", {}, {}),
    ("attribute_not_exists(PK)", {}, {}),
    ("attribute_not_exists(PK) AND attribute_not_exists(SK)", {}, {}),
    ("PK = :pk", {}, {":pk": "p"}),
    ("PK = :pk AND begins_with(SK, :prefix)", {}, {":pk": "p", ":prefix": "s"}),
    ("#pk = :ns AND begins_with(#sk, :prefix)", {"#pk": "PK", "#sk": "SK"}, {":ns": "p", ":prefix": "s"}),
    ("principalKey = :pk AND begins_with(resourceRoleKey, :rp)", {}, {":pk": "p", ":rp": "r"}),
    ("namespaceId = :ns AND #n = :name", {"#n": "name"}, {":ns": "n", ":name": "x"}),
    ("userId = :uid AND begins_with(nsLastActiveAt, :nsp)", {}, {":uid": "u", ":nsp": "n"}),
    ("SK = :sk", {}, {":sk": "s"}),
    (RUN_FENCE_CONDITION, RUN_FENCE_NAMES, {":run": "r", ":generation": 1, ":none": "NONE"}),
    ("attribute_not_exists(lockedAt) OR lockedAt < :stale", {}, {":stale": 1}),
    ("attribute_not_exists(PK) OR namespaceId = :ns", {}, {":ns": "n"}),
    ("attribute_exists(PK) AND #run = :this_run", {"#run": "r"}, {":this_run": "r"}),
    (":next = #total", {"#total": "total"}, {":next": 2}),
    (
        "#status = :deleting AND #delete_run = :delete_run",
        {"#status": "s", "#delete_run": "d"},
        {":deleting": "D", ":delete_run": "r"},
    ),
    (
        "#status IN (:completed, :scan_failed, :scan_stopped) AND attribute_not_exists(#generation)",
        {"#status": "s", "#generation": "g"},
        {":completed": "C", ":scan_failed": "F", ":scan_stopped": "S"},
    ),
    ("attribute_not_exists(PK) OR attribute_not_exists(acquired_ts) OR acquired_ts < :stale", {}, {":stale": 1}),
    (
        "attribute_exists(PK) AND attribute_not_exists(closed) "
        "AND (attribute_not_exists(revision) OR revision <= :rev)",
        {},
        {":rev": 3},
    ),
    (
        "#s = :in_progress AND #m = :offset AND (attribute_not_exists(#next) OR #next = :offset) "
        "AND (attribute_not_exists(#c) OR #c = :chunk_size) AND :end <= #total",
        {"#s": "status", "#m": "mp", "#next": "next", "#c": "cs", "#total": "total"},
        {":in_progress": "IP", ":offset": 0, ":chunk_size": 10, ":end": 10},
    ),
    (
        "#s = :in_progress AND #next = :offset "
        "AND (attribute_not_exists(#processed) OR NOT contains(#processed, :offset)) "
        "AND #plan.#plan_offset = :offset AND attribute_not_exists(#plan)",
        {"#s": "status", "#next": "next", "#processed": "processed", "#plan": "plan", "#plan_offset": "offset"},
        {":in_progress": "IP", ":offset": 0},
    ),
    (
        "attribute_exists(#pk) AND #source_type = :documents AND #status = :registered "
        "AND ((attribute_not_exists(#run) AND attribute_not_exists(#generation)) "
        "OR (#run = :run AND #generation = :one))",
        {"#pk": "PK", "#source_type": "t", "#status": "s", "#run": "r", "#generation": "g"},
        {":documents": "D", ":registered": "R", ":run": "r", ":one": 1},
    ),
    (
        "begins_with(SK, :src_prefix) AND athenaDatabase = :database AND sourceSubType = :sub_type "
        "AND NOT (PK = :pk AND SK = :sk)",
        {},
        {":src_prefix": "SRC#", ":database": "d", ":sub_type": "t", ":pk": "p", ":sk": "s"},
    ),
    ("attribute_exists(PK) AND #st <> :deleting", {"#st": "status"}, {":deleting": "D"}),
    (
        "attribute_exists(PK) AND NOT (#status IN (:deleting, :delete_failed))",
        {"#status": "s"},
        {":deleting": "D", ":delete_failed": "F"},
    ),
    ("attribute_not_exists(#s) OR #s <> :forbidden_status", {"#s": "status"}, {":forbidden_status": "X"}),
    ("contains(PK, :proposal_marker)", {}, {":proposal_marker": "#PROPOSAL#"}),
    ("(source_type = :src OR attribute_not_exists(source_type))", {}, {":src": "s"}),
    ("attribute_not_exists(title) OR title = :empty", {}, {":empty": ""}),
    ("attribute_not_exists(active_turn) AND last_seq = :prev", {}, {":prev": 1}),
    (
        "attribute_not_exists(#st) AND #s IN (:p, :up, :af) AND #rid = :rid",
        {"#st": "st", "#s": "s", "#rid": "rid"},
        {":p": "P", ":up": "U", ":af": "A", ":rid": "r"},
    ),
    (
        "#st.#rev = :exp AND #s IN (:p, :u, :af)",
        {"#st": "st", "#rev": "rev", "#s": "s"},
        {":exp": 1, ":p": "P", ":u": "U", ":af": "A"},
    ),
    ("namespaceId = :ns AND attribute_not_exists(graphClusterApprovalToken)", {}, {":ns": "n"}),
]


@pytest.mark.parametrize(("expr", "names", "values"), REPO_CONDITIONS)
def test_repo_conditions_translate(expr: str, names: dict[str, str], values: dict[str, Any]) -> None:
    sql, params = _cond(expr, names, values)
    assert sql
    for value in values.values():
        if isinstance(value, str) and len(value) > 1:
            assert value not in sql


REPO_UPDATES: list[tuple[str, dict[str, str], dict[str, Any]]] = [
    ("SET heartbeat_ts = :ts, updated_at = :now", {}, {":ts": 1, ":now": "n"}),
    (
        "SET #s = :s, #updated = :ts REMOVE #plan, #claim_offset",
        {"#s": "s", "#updated": "u", "#plan": "p", "#claim_offset": "c"},
        {":s": "S", ":ts": 1},
    ),
    ("DELETE #active :execution_set REMOVE #acquired", {"#active": "a", "#acquired": "q"}, {":execution_set": {"e"}}),
    (
        "ADD #active :execution_set SET #acquired = :now",
        {"#active": "a", "#acquired": "q"},
        {":execution_set": {"e"}, ":now": 1},
    ),
    ("ADD graphs :g SET superseded = if_not_exists(superseded, :none)", {}, {":g": {"g"}, ":none": {}}),
    ("DELETE graphs :gs REMOVE superseded.#g", {"#g": "g"}, {":gs": {"g"}}),
    (
        "SET #run = :run, #generation = :one, #cancel = if_not_exists(#cancel, :none)",
        {"#run": "r", "#generation": "g", "#cancel": "c"},
        {":run": "r", ":one": 1, ":none": "N"},
    ),
    (
        "SET #errors = list_append(if_not_exists(#errors, :empty), :errors)",
        {"#errors": "e"},
        {":empty": [], ":errors": ["x"]},
    ),
    (
        "SET last_seq = :s, #turns.#t.last_seq = :s, #turns.#t.#st = :failed",
        {"#turns": "turns", "#t": "t", "#st": "st"},
        {":s": 1, ":failed": "F"},
    ),
    ("SET applied_by = :by, applied_at = :at REMOVE stale", {}, {":by": "b", ":at": "a"}),
    ("SET superseded.g1 = if_not_exists(superseded.g1, :now)", {}, {":now": "n"}),
    ("ADD #n0 :v0, #n1 :v1", {"#n0": "a", "#n1": "b"}, {":v0": 1, ":v1": Decimal("2.5")}),
]


@pytest.mark.parametrize(("expr", "names", "values"), REPO_UPDATES)
def test_repo_updates_translate(expr: str, names: dict[str, str], values: dict[str, Any]) -> None:
    sql, _ = _update(expr, names, values)
    assert sql.count("cur.item") >= 1


def test_condition_objects_render_and_translate() -> None:
    active = "activeExecutions"
    cond = Attr(active).not_exists() | Attr(active).size().lt(10)
    expr, names, values = condition_object_to_expression(cond)
    sql, params = _cond(expr, names, values)
    assert "char_length" in sql and params["p0"] == [active]
    expr, names, values = condition_object_to_expression(~Attr(active).contains("exec-1"))
    assert _cond(expr, names, values)[0].startswith("(NOT coalesce(CASE jsonb_typeof(")
    key = Key("PK").eq("NS#1") & Key("SK").begins_with("SRC#")
    expr, names, values = condition_object_to_expression(key, is_key_condition=True)
    sql, params = _cond(expr, names, values, key_columns=KEY_COLUMNS)
    assert sql == "(coalesce(t.pk = %(p0)s, false) AND (t.sk LIKE %(p1)s))"
    assert params == {"p0": "NS#1", "p1": "SRC#%"}


# ── Unsupported or malformed syntax raises ──────────────────────────────────

UNSUPPORTED_CONDITIONS = [
    pytest.param("a BETWEEN :x AND :y", {":x": 1, ":y": 2}, id="between"),
    pytest.param("attribute_type(a, :t)", {":t": "S"}, id="attribute_type"),
    pytest.param("a[0] = :x", {":x": 1}, id="list-index"),
    pytest.param("a = :missing", {}, id="undefined-value"),
    pytest.param("#missing = :x", {":x": 1}, id="undefined-name"),
    pytest.param("a = :x b", {":x": 1}, id="trailing-token"),
    pytest.param("a = :x AND", {":x": 1}, id="dangling-and"),
    pytest.param("(a = :x", {":x": 1}, id="unclosed-paren"),
    pytest.param("size(a) < :x", {":x": "s"}, id="size-vs-string"),
    pytest.param("a < :x", {":x": True}, id="ordering-on-bool"),
    pytest.param("a < b", {}, id="ordering-two-paths"),
    pytest.param("begins_with(a, :x)", {":x": 1}, id="begins_with-number"),
    pytest.param("unknown_fn(a)", {}, id="unknown-function"),
    pytest.param("a != :x", {":x": 1}, id="bang-equals"),
    pytest.param(":x = :x", {":x": 1}, id="two-values"),
    pytest.param("", {}, id="empty"),
    pytest.param("a = :x; DROP TABLE t", {":x": 1}, id="semicolon"),
]


@pytest.mark.parametrize(("expr", "values"), UNSUPPORTED_CONDITIONS)
def test_unsupported_conditions_raise(expr: str, values: dict[str, Any]) -> None:
    with pytest.raises(ExpressionError):
        _cond(expr, None, values)


UNSUPPORTED_UPDATES = [
    pytest.param("SET a = a + :x", {":x": 1}, id="arithmetic-plus"),
    pytest.param("SET a = a - :x", {":x": 1}, id="arithmetic-minus"),
    pytest.param("SET a = :x SET b = :x", {":x": 1}, id="duplicate-clause"),
    pytest.param("SET a :x", {":x": 1}, id="missing-equals"),
    pytest.param("UPSERT a = :x", {":x": 1}, id="unknown-clause"),
    pytest.param("ADD a :x", {":x": "s"}, id="add-string"),
    pytest.param("DELETE a :x", {":x": 1}, id="delete-number"),
    pytest.param("SET a = size(b)", {}, id="function-in-set"),
    pytest.param("ADD a :x", {":x": set()}, id="empty-set"),
]


@pytest.mark.parametrize(("expr", "values"), UNSUPPORTED_UPDATES)
def test_unsupported_updates_raise(expr: str, values: dict[str, Any]) -> None:
    with pytest.raises((ExpressionError, ValueError)):
        _update(expr, None, values)


def test_values_are_bound_never_inlined() -> None:
    hostile = "x' OR 1=1 --"
    sql, params = _cond("#n = :v AND begins_with(#n, :v)", {"#n": "a'); DROP TABLE t; --"}, {":v": hostile})
    assert hostile not in sql and "DROP" not in sql
    assert params["p0"] == ["a'); DROP TABLE t; --"]


# ── JSON type encoding ──────────────────────────────────────────────────────


def test_round_trip_keeps_dynamodb_types() -> None:
    item = {
        "s": "é",
        "n": 3,
        "d": Decimal("1.50"),
        "b": True,
        "z": None,
        "ss": {"b", "a"},
        "ns": {1, Decimal(2)},
        "bin": b"\x00\x01",
        "bs": {Binary(b"x")},
        "l": [1, "x", {"m": [Decimal("0.1")]}],
    }
    decoded = from_json(to_json(item))
    assert decoded == {
        "s": "é",
        "n": Decimal(3),
        "d": Decimal("1.50"),
        "b": True,
        "z": None,
        "ss": {"a", "b"},
        "ns": {Decimal(1), Decimal(2)},
        "bin": Binary(b"\x00\x01"),
        "bs": {Binary(b"x")},
        "l": [Decimal(1), "x", {"m": [Decimal("0.1")]}],
    }
    assert to_json({"ss": {"b", "a"}}) == '{"ss":{"$SS":["a","b"]}}'


@pytest.mark.parametrize(
    ("value", "error"),
    [
        (1.5, TypeError),
        (Decimal("NaN"), ValueError),
        (set(), ValueError),
        ({"a", 1}, TypeError),
        ({"$SS": ["x"]}, ValueError),
        ({1: "x"}, TypeError),
        (object(), TypeError),
    ],
)
def test_unstorable_values_raise(value: Any, error: type[Exception]) -> None:
    with pytest.raises(error):
        to_json(value)
