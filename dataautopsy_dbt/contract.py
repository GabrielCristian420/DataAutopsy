"""Strict v1 case decoding and a compatibility check for trusted models.

This validator is deliberately restrictive and is not a security sandbox.
"""

import json
import re
import stat
from dataclasses import dataclass
from pathlib import Path


class ContractError(ValueError):
    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class Column:
    name: str
    type: str


@dataclass(frozen=True)
class Batch:
    id: str
    rows: tuple[tuple, ...]


@dataclass(frozen=True)
class Case:
    id: str
    source_name: str
    table: str
    columns: tuple[Column, ...]
    identity: tuple[str, ...]
    batches: tuple[Batch, ...]


_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")
_COLUMN_NAME = re.compile(r"(?=.{1,63}$)_?[a-z][a-z0-9_]*")
_TYPES = {
    "INTEGER": (-(2**31), 2**31 - 1),
    "BIGINT": (-(2**63), 2**63 - 1),
    "VARCHAR": None,
    "BOOLEAN": None,
}


def _invalid():
    raise ContractError("invalid_case", "Invalid case input")


def _unsupported():
    raise ContractError("unsupported", "Model is outside the supported SQL scope")


def _identifier(value):
    return isinstance(value, str) and _IDENTIFIER.fullmatch(value) is not None


def _object(value, keys):
    if not isinstance(value, dict) or set(value) != set(keys):
        _invalid()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            _invalid()
        result[key] = value
    return result


def _constant(_value):
    _invalid()


def load_case(path: Path) -> Case:
    try:
        path = Path(path)
        # Reject symlinks in every existing component, including the final file.
        absolute = path.absolute()
        for part in (absolute, *absolute.parents):
            if part.is_symlink():
                _invalid()
        if not stat.S_ISREG(path.stat().st_mode):
            _invalid()
        with path.open("rb") as handle:
            raw = handle.read(2 * 1024 * 1024 + 1)
        if len(raw) > 2 * 1024 * 1024:
            _invalid()
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant)
        _object(data, ("version", "id", "contract", "source", "identity", "batches"))
        if (
            type(data["version"]) is not int
            or data["version"] != 1
            or data["contract"] != "full_refresh_equivalence"
            or not _identifier(data["id"])
        ):
            _invalid()
        source = data["source"]
        _object(source, ("name", "table", "columns"))
        if not _identifier(source["name"]) or not _identifier(source["table"]):
            _invalid()
        raw_columns = source["columns"]
        if not isinstance(raw_columns, list) or not 1 <= len(raw_columns) <= 64:
            _invalid()
        columns = []
        for col in raw_columns:
            _object(col, ("name", "type"))
            if (
                not isinstance(col["name"], str)
                or not _COLUMN_NAME.fullmatch(col["name"])
                or not isinstance(col["type"], str)
                or col["type"] not in _TYPES
            ):
                _invalid()
            columns.append(Column(col["name"], col["type"]))
        if len({c.name for c in columns}) != len(columns):
            _invalid()
        identity = data["identity"]
        if (
            not isinstance(identity, list)
            or len(identity) > 4
            or any(not _identifier(x) for x in identity)
            or len(set(identity)) != len(identity)
        ):
            _invalid()
        raw_batches = data["batches"]
        if not isinstance(raw_batches, list) or not 2 <= len(raw_batches) <= 8:
            _invalid()
        batches, count, ids = [], 0, set()
        for batch in raw_batches:
            _object(batch, ("id", "rows"))
            batch_id, rows = batch["id"], batch["rows"]
            if (
                not _identifier(batch_id)
                or batch_id == "retry"
                or batch_id in ids
                or not isinstance(rows, list)
                or not rows
            ):
                _invalid()
            ids.add(batch_id)
            count += len(rows)
            if count > 10000:
                _invalid()
            decoded = []
            for row in rows:
                if not isinstance(row, list) or len(row) != len(columns):
                    _invalid()
                for value, col in zip(row, columns):
                    if value is None:
                        continue
                    if col.type in ("INTEGER", "BIGINT"):
                        lo, hi = _TYPES[col.type]
                        if type(value) is not int or not lo <= value <= hi:
                            _invalid()
                    elif col.type == "VARCHAR":
                        if not isinstance(value, str):
                            _invalid()
                        # JSON escapes can encode lone surrogates that DuckDB cannot store.
                        value.encode("utf-8")
                    elif type(value) is not bool:
                        _invalid()
                decoded.append(tuple(row))
            batches.append(Batch(batch_id, tuple(decoded)))
        return Case(
            data["id"],
            source["name"],
            source["table"],
            tuple(columns),
            tuple(identity),
            tuple(batches),
        )
    except ContractError:
        raise
    except (OSError, ValueError, TypeError, RecursionError, UnicodeError):
        _invalid()


# Recognize Jinja by exact grammar, never evaluate it. SQL identifiers are
# deliberately unquoted here; no arbitrary functions, relations or statements.
_CONFIG = re.compile(r"\{\{\s*config\s*\((.*?)\)\s*\}\}", re.I | re.S)
_CONFIG_ITEM = re.compile(r"\s*([a-z_]+)\s*=\s*(['\"])([a-z0-9_+]+)\2\s*\Z", re.I)
_SOURCE = re.compile(
    r"\{\{\s*source\s*\(\s*(['\"])([a-z][a-z0-9_]{0,62})\1\s*,\s*(['\"])([a-z][a-z0-9_]{0,62})\3\s*\)\s*\}\}"
)
_THIS = re.compile(r"\{\{\s*this\s*\}\}")
_IF = re.compile(r"\{%\s*if\s+is_incremental\s*\(\s*\)\s*%\}(.*?)\{%\s*endif\s*%\}", re.S)
_TOKEN = re.compile(
    r"\s*(?:(?P<ident>[A-Za-z_][A-Za-z_0-9]*)|(?P<number>[0-9]+)|(?P<string>'(?:''|[^'])*')|(?P<op>->>|<=|>=|<>|!=|[(),.*+\-/=<>]))"
)
_RESERVED = frozenset(
    "select from where as and or not null is true false distinct case when then else end in like between union join on with limit order group having qualify window over filter exists cast current_date current_timestamp".split()
)
_FUNCTIONS = frozenset(
    ("max", "min", "sum", "count", "avg", "coalesce", "lower", "upper", "length", "abs")
)


class _SQL:
    def __init__(self, text):
        self.tokens = []
        pos = 0
        while pos < len(text):
            if text[pos:].strip() == "":
                break
            m = _TOKEN.match(text, pos)
            if not m:
                _unsupported()
            self.tokens.append(
                m.group(m.lastgroup).lower() if m.lastgroup != "string" else m.group(m.lastgroup)
            )
            pos = m.end()
        self.i = 0
        self.relations = {"__da_source", "__da_this"}

    def identifier(self, pattern=_IDENTIFIER):
        token = self.peek()
        if not pattern.fullmatch(token or "") or token in _RESERVED:
            _unsupported()
        self.i += 1
        return token

    def peek(self):
        return self.tokens[self.i] if self.i < len(self.tokens) else None

    def take(self, token):
        if self.peek() == token:
            self.i += 1
            return True
        return False

    def require(self, token):
        if not self.take(token):
            _unsupported()

    def expression(self):
        self.atom()
        while self.peek() in (
            "+",
            "-",
            "*",
            "/",
            "=",
            "<",
            ">",
            "<=",
            ">=",
            "<>",
            "!=",
            "and",
            "or",
            "is",
        ):
            op = self.peek()
            self.i += 1
            if op == "is":
                self.take("not")
                self.require("null")
            else:
                self.atom()

    def atom(self):
        token = self.peek()
        if token in ("not", "+", "-"):
            self.i += 1
            self.atom()
        elif self.take("("):
            if self.peek() == "select":
                self.select()
            else:
                self.expression()
            self.require(")")
        elif token is not None and (
            token.isdigit() or token.startswith("'") or token in ("null", "true", "false", "*")
        ):
            self.i += 1
        elif (
            token is not None
            and re.fullmatch(r"[a-z_][a-z_0-9]*", token)
            and token not in _RESERVED
        ):
            self.i += 1
            qualified = self.take(".")
            if qualified:
                # The leading underscore exception is for columns, not relation names.
                if not _identifier(token):
                    _unsupported()
                if not self.take("*"):
                    self.identifier(_COLUMN_NAME)
            if self.take("->>"):
                # Only a single literal field on a column, never a dynamic path.
                if not re.fullmatch(r"'[A-Za-z_][A-Za-z0-9_]*'", self.peek() or ""):
                    _unsupported()
                self.i += 1
            elif self.take("("):
                if qualified or token not in _FUNCTIONS:
                    _unsupported()
                if not self.take(")"):
                    self.expression()
                    while self.take(","):
                        self.expression()
                    self.require(")")
        else:
            _unsupported()

    def select(self):
        self.require("select")
        self.take("distinct")
        while True:
            self.expression()
            if self.take("as"):
                self.identifier()
            if not self.take(","):
                break
        self.require("from")
        if self.peek() not in self.relations:
            _unsupported()
        self.i += 1
        if self.take("as"):
            self.identifier()
        elif _identifier(self.peek()) and self.peek() not in _RESERVED:
            self.identifier()
        if self.take("where"):
            self.expression()

    def validate(self):
        if self.take("with"):
            while True:
                name = self.identifier()
                if name in self.relations:
                    _unsupported()
                self.require("as")
                self.require("(")
                self.select()
                self.require(")")
                self.relations.add(name)
                if not self.take(","):
                    break
        self.select()
        if self.peek() is not None:
            _unsupported()


def validate_scope(model_bytes: bytes, configured_key: str, case: Case) -> str:
    try:
        if not isinstance(model_bytes, bytes) or not _identifier(configured_key):
            _unsupported()
        text = model_bytes.decode("utf-8")
        if "__da_source" in text.lower() or "__da_this" in text.lower() or "{#" in text:
            _unsupported()
        configs = list(_CONFIG.finditer(text))
        if len(configs) != 1 or text[: configs[0].start()].strip():
            _unsupported()
        config = {}
        for item in configs[0].group(1).rstrip().removesuffix(",").split(","):
            match = _CONFIG_ITEM.fullmatch(item)
            if not match or match[1] in config:
                _unsupported()
            config[match[1]] = match[3]
        strategy = config.get("incremental_strategy")
        expected = {"materialized": "incremental", "incremental_strategy": strategy}
        if strategy != "append" or configured_key != "none":
            expected["unique_key"] = configured_key
        if strategy not in ("delete+insert", "append") or config != expected:
            _unsupported()
        text = text[configs[0].end() :]
        sources = list(_SOURCE.finditer(text))
        if len(sources) != 1 or (sources[0][2], sources[0][4]) != (case.source_name, case.table):
            _unsupported()
        text = _SOURCE.sub("__da_source", text)
        blocks = list(_IF.finditer(text))
        if len(blocks) > 1:
            _unsupported()
        if blocks:
            block = blocks[0]
            if _THIS.search(text[: block.start()] + text[block.end() :]):
                _unsupported()
            if len(_THIS.findall(block[1])) > 1:
                _unsupported()
            base = text[: block.start()] + text[block.end() :]
            expanded = (
                text[: block.start()] + _THIS.sub("__da_this", block[1]) + text[block.end() :]
            )
        else:
            base = expanded = text
        for variant in (base, expanded):
            # SQL quotes do not keep dbt from evaluating embedded Jinja.
            if "{{" in variant or "{%" in variant:
                _unsupported()
            _SQL(variant).validate()
        return strategy
    except ContractError:
        raise
    except (UnicodeError, ValueError, TypeError, RecursionError, AttributeError):
        _unsupported()
