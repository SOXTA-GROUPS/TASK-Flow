import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from taskflow import FlowError, Store, condition_matches, evaluate, read_json, validate_config, validate_event

ROOT = Path(__file__).resolve().parent
RULES = ROOT / "rules.json"
PURCHASE = ROOT / "purchase.json"
SUPPORT = ROOT / "support.json"


class RuleTests(unittest.TestCase):
    def setUp(self):
        self.config = read_json(RULES)

    def test_examples_valid(self):
        validate_config(self.config)
        validate_event(read_json(PURCHASE))

    def test_first_match_wins(self):
        event = {"id":"x","fields":{"valid":False,"amount":6000}}
        self.assertEqual(evaluate(self.config,event)[0], "invalid-request")

    def test_fallback(self):
        self.assertEqual(evaluate(self.config, {"id":"x","fields":{}})[0], "default")

    def test_missing_does_not_match_ne(self):
        self.assertFalse(condition_matches({}, {"field":"a","op":"ne","value":0}))

    def test_numeric_comparison_not_boolean(self):
        self.assertFalse(condition_matches({"a":True},{"field":"a","op":"ge","value":1}))
        self.assertFalse(condition_matches({"a":True},{"field":"a","op":"eq","value":1}))

    def test_exists_includes_null(self):
        self.assertTrue(condition_matches({"a":None},{"field":"a","op":"exists"}))

    def test_numeric_order(self):
        for op, target, expected in [("lt", 4, True),("le",3,True),("gt",3,False),("ge",3,True)]:
            self.assertEqual(condition_matches({"a":3},{"field":"a","op":op,"value":target}),expected)

    def test_invalid_action(self):
        self.config["default"] = {"type":"exec","queue":"x"}
        with self.assertRaises(FlowError): validate_config(self.config)

    def test_duplicate_rule(self):
        self.config["rules"].append(copy.deepcopy(self.config["rules"][0]))
        with self.assertRaises(FlowError): validate_config(self.config)

    def test_invalid_condition(self):
        self.config["rules"][0]["all"][0]["op"] = "eval"
        with self.assertRaises(FlowError): validate_config(self.config)

    def test_invalid_event_fields(self):
        with self.assertRaises(FlowError): validate_event({"id":"x","fields":{"nested":{}}})

    def test_duplicate_json_keys(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp)/"bad.json"
            p.write_text('{"a":1,"a":2}')
            with self.assertRaises(FlowError): read_json(p)

    def test_infinite_values(self):
        with self.assertRaises(FlowError):
            validate_event({"id":"x","fields":{"a":float("inf")}})


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name)/"state.db"
        self.store = Store(self.db)
        self.config = read_json(RULES)
        self.event = read_json(PURCHASE)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_idempotency_and_collision(self):
        self.assertFalse(self.store.submit(self.config,self.event)["duplicate"])
        self.assertTrue(self.store.submit(self.config,self.event)["duplicate"])
        self.assertEqual(len(self.store.audit(self.event["id"])),1)
        self.event["fields"]["amount"] = 1
        with self.assertRaises(FlowError): self.store.submit(self.config,self.event)

    def test_approval_transition_and_persistence(self):
        self.assertEqual(self.store.submit(self.config,self.event)["status"],"PENDING_APPROVAL")
        self.assertEqual(self.store.decide("demo-001","approve","local-reviewer")["status"],"ROUTED")
        self.store.close()
        self.store = Store(self.db)
        self.assertEqual(self.store.view("demo-001")["status"],"ROUTED")
        self.assertEqual([x["transition"] for x in self.store.audit("demo-001")],["PENDING_APPROVAL","APPROVED"])
        with self.assertRaises(FlowError): self.store.decide("demo-001","reject","local-reviewer")

    def test_reject_transition(self):
        self.store.submit(self.config,self.event)
        self.assertEqual(self.store.decide("demo-001","reject","local-reviewer")["status"],"REJECTED")

    def test_direct_route_cannot_be_approved(self):
        event = read_json(SUPPORT)
        self.assertEqual(self.store.submit(self.config,event)["queue"],"priority-support")
        with self.assertRaises(FlowError): self.store.decide(event["id"],"approve","local-reviewer")


class CliTests(unittest.TestCase):
    def test_real_cli_lifecycle(self):
        with tempfile.TemporaryDirectory() as temp:
            db = str(Path(temp)/"cli.db")
            def run(*args, success=True):
                p = subprocess.run([sys.executable,str(ROOT/"taskflow.py"),"--db",db,*map(str,args)],
                                   capture_output=True,text=True)
                self.assertEqual(p.returncode,0 if success else 2,p.stderr)
                return json.loads(p.stdout) if success else p.stderr
            self.assertTrue(run("validate",RULES)["valid"])
            self.assertEqual(run("submit",RULES,PURCHASE)["status"],"PENDING_APPROVAL")
            self.assertEqual(run("decide","demo-001","approve","--actor","demo-reviewer")["status"],"ROUTED")
            self.assertTrue(run("submit",RULES,PURCHASE)["duplicate"])
            self.assertEqual(run("show","demo-001")["status"],"ROUTED")
            self.assertEqual(len(run("audit","demo-001")),2)
            self.assertIn("only pending",run("decide","demo-001","reject","--actor","demo-reviewer",success=False))
            self.assertEqual(run("submit",RULES,SUPPORT)["queue"],"priority-support")

    def test_cli_invalid_json(self):
        with tempfile.TemporaryDirectory() as temp:
            invalid = Path(temp)/"invalid.json"
            invalid.write_text("not JSON")
            p = subprocess.run([sys.executable,str(ROOT/"taskflow.py"),"validate",str(invalid)],
                               capture_output=True,text=True)
            self.assertEqual(p.returncode,2)
            self.assertIn("error:",p.stderr)


if __name__ == "__main__":
    unittest.main()
