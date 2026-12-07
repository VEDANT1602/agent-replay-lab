"""Verify a committed receiver effect survives the sender exiting before it records the ack."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile
import unittest

from replaylab.engine import Engine, Receiver


ROOT = Path(__file__).resolve().parents[1]


class ExitBeforeAck(unittest.TestCase):
    def test_new_worker_retries_a_durably_received_event(self):
        with tempfile.TemporaryDirectory() as directory:
            workflow = Path(directory) / "workflow.db"
            destination = Path(directory) / "destination.db"
            engine = Engine(workflow)
            try:
                spec = json.loads((ROOT / "data/workflow.json").read_bytes())
                engine.create("demo", spec["tasks"], spec["budget"])
                claim = engine.claim("demo", "first", 1)
                engine.complete(claim, claim.execute(), 1.1)
            finally:
                engine.close()

            # Exit directly after the receiver commits. The sender cannot acknowledge.
            worker = """
import os, sys
from replaylab.engine import Engine, Receiver
engine = Engine(sys.argv[1])
event, = engine.pending_events("demo")
assert Receiver(sys.argv[2]).receive(event)
os._exit(23)
"""
            child = subprocess.run([sys.executable, "-c", worker, str(workflow), str(destination)],
                                   cwd=ROOT, capture_output=True, text=True, timeout=30)
            self.assertEqual(23, child.returncode, child.stderr)
            engine = Engine(workflow)
            receiver = Receiver(destination)
            try:
                pending, = engine.pending_events("demo")
                self.assertFalse(receiver.receive(pending))
                self.assertEqual(1, receiver.count())
                engine.acknowledge(pending["event_id"])
                self.assertEqual([], engine.pending_events("demo"))
            finally:
                receiver.close()
                engine.close()
