import tempfile
import unittest

from kotoydb import LocalAccount
from kotoydb.jepsen import History, check, run


class Recorder:
    """Builds histories by hand. Each call appends invoke and completion events at the given times."""

    def __init__(self):
        self.history = History()

    def _add(self, **event):
        event["index"] = len(self.history.events)
        self.history.events.append(event)

    def write(self, process, key, value, start, end, lsn=None, outcome="ok", region="tokyo"):
        self._add(process=process, region=region, type="invoke", f="write", key=key, value=value, time=start)
        self._add(process=process, region=region, type=outcome, f="write", key=key, value=value, time=end,
                  **({"lsn": lsn} if outcome == "ok" else {}))
        return self

    def read(self, process, key, start, end, lsn, item=None, region="osaka"):
        """item is (value, version) or None."""
        self._add(process=process, region=region, type="invoke", f="read", key=key, time=start)
        self._add(process=process, region=region, type="ok", f="read", key=key, time=end, lsn=lsn,
                  items={key: list(item)} if item else {})
        return self

    def final(self, lsn, items, region="tokyo", member=1):
        self._add(process="final", region=region, member=member, type="ok", f="read_all", time=99, lsn=lsn,
                  items={key: list(value) for key, value in items.items()})
        return self


def violations(report):
    return {name: result["violations"] for name, result in report["checks"].items() if result["violations"]}


class CheckerTest(unittest.TestCase):
    def test_a_linearizable_history_passes_every_check(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 1.0, lsn=1)
             .read(1, "a", 0.5, 0.6, lsn=0)              # concurrent with the write: may miss it
             .read(1, "a", 1.1, 1.2, lsn=1, item=(1, 1))
             .write(0, "b", 2, 1.3, 1.4, lsn=2)
             .read(1, "a", 1.5, 1.6, lsn=2, item=(1, 1))  # b changed, a did not
             .final(2, {"a": (1, 1), "b": (2, 2)})
             .final(2, {"a": (1, 1), "b": (2, 2)}, region="osaka"))
        report = check(h.history, "strong", bound_versions=0)
        self.assertTrue(report["valid"], report)
        self.assertEqual(violations(report), {})

    def test_stale_read_breaks_linearizability_but_not_eventual(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 1.0, lsn=1)
             .read(1, "a", 2.0, 2.1, lsn=0))             # another region still has nothing
        self.assertEqual(violations(check(h.history, "strong")), {"linearizable": 1})
        self.assertFalse(check(h.history, "strong")["valid"])
        self.assertTrue(check(h.history, "eventual")["valid"])

    def test_reads_must_not_go_back_in_real_time(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .write(0, "a", 2, 5.0, None, outcome="info")  # unknown outcome, still in flight
             .read(1, "a", 5.1, 5.2, lsn=2, item=(2, 2), region="tokyo")
             .read(2, "a", 5.3, 5.4, lsn=1, item=(1, 1), region="virginia"))
        report = check(h.history, "strong")
        self.assertEqual(violations(report), {"linearizable": 1})
        # A write with an unknown outcome is learned from the read that saw it.
        self.assertEqual(report["checks"]["valid"]["violations"], 0)

    def test_session_needs_read_your_writes_and_monotonic_reads(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .read(0, "a", 0.2, 0.3, lsn=0)              # own write is missing
             .read(1, "a", 0.4, 0.5, lsn=1, item=(1, 1))
             .read(1, "a", 0.6, 0.7, lsn=0))             # went back
        self.assertEqual(violations(check(h.history, "session")),
                         {"linearizable": 2, "session": 2, "monotonic": 1})
        self.assertFalse(check(h.history, "session")["valid"])
        self.assertTrue(check(h.history, "prefix")["valid"])

    def test_a_read_must_be_the_state_after_its_lsn(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .write(0, "b", 2, 0.2, 0.3, lsn=2)
             .write(0, "a", 3, 0.4, 0.5, lsn=3)
             .read(1, "a", 1.0, 1.1, lsn=3, item=(1, 1)))  # says LSN 3 but shows a before its third write
        self.assertEqual(violations(check(h.history, "prefix")), {"prefix": 1})
        self.assertFalse(check(h.history, "prefix")["valid"])
        self.assertTrue(check(h.history, "eventual")["valid"])

    def test_invalid_values_fail_every_level(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, outcome="fail")
             .read(1, "a", 0.2, 0.3, lsn=1, item=(1, 1))   # a failed write became visible
             .read(1, "b", 0.4, 0.5, lsn=1, item=(42, 1))  # nobody wrote 42
             .write(0, "c", 5, 1.0, 1.1, lsn=2)
             .read(1, "c", 0.6, 0.7, lsn=2, item=(5, 2)))  # read before the write started
        report = check(h.history, "eventual")
        self.assertEqual(report["checks"]["valid"]["violations"], 3)
        self.assertFalse(report["valid"])

    def test_bounded_staleness_counts_versions_behind_acknowledged_writes(self):
        h = Recorder()
        for lsn in range(1, 6):
            h.write(0, "a", lsn, lsn, lsn + 0.1, lsn=lsn)
        h.read(1, "a", 10.0, 10.1, lsn=3, item=(3, 3))     # two behind
        self.assertTrue(check(h.history, "bounded", bound_versions=2)["valid"])
        self.assertEqual(violations(check(h.history, "bounded", bound_versions=1)), {"bounded": 1, "linearizable": 1})

    def test_convergence_finds_divergent_members_and_lost_writes(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .write(0, "a", 2, 0.2, 0.3, lsn=2)
             .final(1, {"a": (1, 1)})
             .final(1, {"a": (1, 1)}, region="osaka"))
        report = check(h.history, "eventual")
        self.assertEqual(report["checks"]["convergence"]["examples"][0]["message"],
                         "an acknowledged write is missing at the end")
        # One member caught up and the others did not: all three disagree, and nothing is lost any more.
        h.final(2, {"a": (2, 2)}, region="virginia")
        report = check(h.history, "eventual")
        self.assertEqual(report["checks"]["convergence"]["violations"], 3)
        self.assertEqual({e["message"] for e in report["checks"]["convergence"]["examples"]},
                         {"members disagree after healing"})


class JepsenRunTest(unittest.TestCase):
    """A short run against real processes: two regions, strong, a node killed every two seconds."""

    def test_strong_history_under_crashes_is_linearizable(self):
        with tempfile.TemporaryDirectory() as directory:
            account = LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, consistency="strong",
                                   rtt_ms={"tokyo/osaka": 20}, strong_timeout_ms=3000)
            with account:
                history = run(account, duration=8, nemesis="kill", interval=2, keys=3, seed=1)
        report = check(history, "strong")
        self.assertTrue(report["valid"], report)
        self.assertGreater(report["operations"].get("ok", 0), 20)
        self.assertTrue(any(e.get("f") == "kill" for e in history.events))
        self.assertEqual(len([e for e in history.events if e.get("process") == "final"]), 6)


if __name__ == "__main__":
    unittest.main()
