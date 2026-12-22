"""TASK Flow: deterministic local workflow routing by SOXTA GROUPS."""
import argparse
import json
import math
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

IDENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
OPS = {"eq", "ne", "lt", "le", "gt", "ge", "exists"}
ACTIONS = {"route", "approval", "reject"}
MAX_BYTES = 1024 * 1024


class FlowError(ValueError):
    """Invalid input, state transition, or collision."""


def strict_json(pairs):
    obj = {}
    for name, value in pairs:
        if name in obj:
            raise FlowError(f"duplicate JSON key: {name}")
        obj[name] = value
    return obj


def read_json(path):
    with Path(path).open("r", encoding="utf-8") as file:
        raw = file.read(MAX_BYTES + 1)
    if len(raw.encode("utf-8")) > MAX_BYTES:
        raise FlowError("JSON exceeds 1 MiB")
    return json.loads(raw, object_pairs_hook=strict_json,
                      parse_constant=lambda x: (_ for _ in ()).throw(FlowError(f"invalid constant: {x}")))


def ident(value, label):
    if not isinstance(value, str) or not IDENT.fullmatch(value):
        raise FlowError(f"{label} must be a 1–64 character identifier")
    return value


def exact(obj, required, optional=()):
    if not isinstance(obj, dict) or not set(required) <= obj.keys() or obj.keys() - set(required) - set(optional):
        raise FlowError(f"expected fields: {', '.join(required)} (optional: {', '.join(optional)})")


def scalar(value):
    return (value is None or type(value) in (str, bool, int)
            or type(value) is float and math.isfinite(value))


def validate_action(action):
    exact(action, ("type",), ("queue",))
    if not isinstance(action["type"], str) or action["type"] not in ACTIONS:
        raise FlowError("unsupported action type")
    if action["type"] in {"route", "approval"}:
        ident(action.get("queue"), "queue")
    elif "queue" in action:
        raise FlowError("reject action cannot specify a queue")


def validate_config(config):
    exact(config, ("rules", "default"))
    if not isinstance(config["rules"], list) or len(config["rules"]) > 100:
        raise FlowError("rules must be a list of at most 100 rules")
    seen = set()
    for rule in config["rules"]:
        exact(rule, ("id", "all", "action"))
        name = ident(rule["id"], "rule id")
        if name in seen or name == "default":
            raise FlowError("duplicate or reserved rule id")
        seen.add(name)
        if not isinstance(rule["all"], list) or not 1 <= len(rule["all"]) <= 30:
            raise FlowError("all must contain 1–30 conditions")
        for cond in rule["all"]:
            exact(cond, ("field", "op"), ("value",))
            ident(cond["field"], "field")
            op = cond["op"]
            if not isinstance(op, str) or op not in OPS:
                raise FlowError("unsupported condition operator")
            if op == "exists":
                if "value" in cond:
                    raise FlowError("exists does not accept a value")
            elif "value" not in cond or not scalar(cond["value"]):
                raise FlowError("condition requires a finite scalar value")
            elif op in {"lt", "le", "gt", "ge"} and type(cond["value"]) not in (int, float):
                raise FlowError("ordered comparisons require a numeric value")
        validate_action(rule["action"])
    validate_action(config["default"])
    return config


def validate_event(event):
    exact(event, ("id", "fields"))
    ident(event["id"], "event id")
    if not isinstance(event["fields"], dict) or len(event["fields"]) > 100:
        raise FlowError("fields must be an object with at most 100 entries")
    for key, value in event["fields"].items():
        ident(key, "field")
        if not scalar(value):
            raise FlowError("event fields must be finite scalar values")
    return event


def condition_matches(fields, condition):
    name, op = condition["field"], condition["op"]
    if op == "exists":
        return name in fields
    if name not in fields:
        return False
    left, right = fields[name], condition["value"]
    numeric = type(left) in (int, float) and type(right) in (int, float)
    if op in {"eq", "ne"}:
        equal = (type(left) is type(right) or numeric) and left == right
        return equal if op == "eq" else not equal
    if not numeric:
        return False
    return {"lt": lambda: left < right, "le": lambda: left <= right,
            "gt": lambda: left > right, "ge": lambda: left >= right}[op]()


def evaluate(config, event):
    for rule in config["rules"]:
        if all(condition_matches(event["fields"], cond) for cond in rule["all"]):
            return rule["id"], rule["action"]
    return "default", config["default"]


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def now():
    return datetime.now(timezone.utc).isoformat()


class Store:
    def __init__(self, database):
        self.db = sqlite3.connect(database, timeout=10)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, payload TEXT NOT NULL, rule TEXT NOT NULL,
                queue TEXT, status TEXT NOT NULL, created TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS audit (
                seq INTEGER PRIMARY KEY, event_id TEXT NOT NULL REFERENCES events(id),
                transition TEXT NOT NULL, actor TEXT NOT NULL, at TEXT NOT NULL
            );
        """)

    def close(self):
        self.db.close()

    def view(self, event_id):
        row = self.db.execute("SELECT id, rule, queue, status, created FROM events WHERE id=?", (event_id,)).fetchone()
        if row is None:
            raise FlowError(f"event not found: {event_id}")
        return dict(row)

    def audit(self, event_id):
        self.view(event_id)
        return [dict(row) for row in self.db.execute(
            "SELECT seq, transition, actor, at FROM audit WHERE event_id=? ORDER BY seq", (event_id,))]

    def submit(self, config, event):
        validate_config(config)
        validate_event(event)
        payload = canonical(event)
        event_id = event["id"]
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            existing = self.db.execute("SELECT payload FROM events WHERE id=?", (event_id,)).fetchone()
            if existing:
                if existing["payload"] != payload:
                    raise FlowError(f"event id collision: {event_id}")
                return dict(self.view(event_id), duplicate=True)
            rule, action = evaluate(config, event)
            status = {"route": "ROUTED", "approval": "PENDING_APPROVAL", "reject": "REJECTED"}[action["type"]]
            self.db.execute("INSERT INTO events VALUES (?,?,?,?,?,?)", (
                event_id, payload, rule, action.get("queue"), status, now()))
            self.db.execute("INSERT INTO audit(event_id,transition,actor,at) VALUES (?,?,?,?)",
                            (event_id, status, "engine", now()))
            return dict(self.view(event_id), duplicate=False)

    def decide(self, event_id, decision, actor):
        ident(event_id, "event id")
        ident(actor, "actor")
        if decision not in {"approve", "reject"}:
            raise FlowError("decision must be approve or reject")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            item = self.view(event_id)
            if item["status"] != "PENDING_APPROVAL":
                raise FlowError("only pending events can be decided")
            status = "ROUTED" if decision == "approve" else "REJECTED"
            self.db.execute("UPDATE events SET status=? WHERE id=?", (status, event_id))
            self.db.execute("INSERT INTO audit(event_id,transition,actor,at) VALUES (?,?,?,?)",
                            (event_id, "APPROVED" if decision == "approve" else "REJECTED", actor, now()))
            return self.view(event_id)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="taskflow.db", help="SQLite database path")
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("validate", help="validate a rule file")
    check.add_argument("config")
    submit = sub.add_parser("submit", help="evaluate and record an event")
    submit.add_argument("config")
    submit.add_argument("event")
    show = sub.add_parser("show", help="view event state")
    show.add_argument("event_id")
    audit = sub.add_parser("audit", help="view transition history")
    audit.add_argument("event_id")
    decide = sub.add_parser("decide", help="resolve a pending approval")
    decide.add_argument("event_id")
    decide.add_argument("decision", choices=["approve", "reject"])
    decide.add_argument("--actor", required=True)
    args = parser.parse_args(argv)
    store = None
    try:
        if args.command == "validate":
            validate_config(read_json(args.config))
            result = {"valid": True}
        elif args.command == "submit":
            config = validate_config(read_json(args.config))
            event = validate_event(read_json(args.event))
            store = Store(args.db)
            result = store.submit(config, event)
        else:
            store = Store(args.db)
            if args.command == "show":
                result = store.view(args.event_id)
            elif args.command == "audit":
                result = store.audit(args.event_id)
            else:
                result = store.decide(args.event_id, args.decision, args.actor)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    except (ValueError, OSError, sqlite3.Error, TypeError, RecursionError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    finally:
        if store:
            store.close()


if __name__ == "__main__":
    sys.exit(main())
