import random
import tempfile
import unittest

from kotoydb import LocalAccount
from kotoydb.jepsen import History, Nemesis, check, run


class Recorder:
    """Builds histories by hand. Each call appends invoke and completion events at the given times."""

    def __init__(self):
        self.history = History()

    def _add(self, **event):
        event["index"] = len(self.history.events)
        self.history.events.append(event)

    def write(self, process, key, value, start, end, lsn=None, outcome="ok", region="tokyo", epoch=0, base=None):
        """base maps a key to the [value, version, epoch] a conditional write expects."""
        fields = dict(key=key, value=value, **({"base": base} if base else {}))
        self._add(process=process, region=region, type="invoke", f="write", time=start, **fields)
        self._add(process=process, region=region, type=outcome, f="write", time=end, **fields,
                  **({"lsn": lsn, "epoch": epoch} if outcome == "ok" else {}))
        return self

    def batch(self, process, writes, start, end, lsn=None, outcome="ok", region="tokyo", epoch=0, base=None):
        fields = dict(writes=writes, base=base or {})
        self._add(process=process, region=region, type="invoke", f="write", time=start, **fields)
        self._add(process=process, region=region, type=outcome, f="write", time=end, **fields,
                  **({"lsn": lsn, "epoch": epoch} if outcome == "ok" else {}))
        return self

    def read(self, process, key, start, end, lsn, item=None, region="osaka", epoch=0):
        """item is (value, version) or None."""
        self._add(process=process, region=region, type="invoke", f="read", key=key, time=start)
        self._add(process=process, region=region, type="ok", f="read", key=key, time=end, lsn=lsn, epoch=epoch,
                  items={key: list(item)} if item else {})
        return self

    def read_all(self, process, start, end, lsn, items, region="osaka", epoch=0):
        self._add(process=process, region=region, type="invoke", f="read_all", key=None, time=start)
        self._add(process=process, region=region, type="ok", f="read_all", key=None, time=end, lsn=lsn, epoch=epoch,
                  items={key: list(value) for key, value in items.items()})
        return self

    def final(self, lsn, items, region="tokyo", member=1, epoch=0):
        self._add(process="final", region=region, member=member, type="ok", f="read_all", time=99, lsn=lsn,
                  epoch=epoch, items={key: list(value) for key, value in items.items()})
        return self

    def failovers(self, starts, undone=()):
        """starts maps each later epoch to the LSN it started at; undone lists (region, epoch, lsn, key, value),
        or (region, epoch, lsn, writes) for an entry of several items."""
        self._add(process="final", type="info", f="epochs", value={str(e): lsn for e, lsn in starts.items()}, time=99)
        for region in sorted({u[0] for u in undone}):
            self._add(process="final", region=region, type="info", f="lost", time=99, value=[
                dict(lsn=u[2], epoch=u[1], undone_in=u[1] + 1, writes=u[3] if len(u) == 4 else {u[3]: u[4]})
                for u in undone if u[0] == region])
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


class WritesCheckerTest(unittest.TestCase):
    """Batches of two items and conditional writes."""

    def test_a_batch_is_seen_whole_and_a_conditional_write_replaces_what_it_read(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .batch(0, {"a": 2, "b": 3}, 0.2, 0.3, lsn=2)
             .read(1, "a", 0.4, 0.5, lsn=2, item=(2, 2))
             .write(1, "a", 4, 0.6, 0.7, lsn=3, base={"a": [2, 2, 0]})  # if_match=2 replaced the batch's a
             .read_all(1, 0.8, 0.9, lsn=3, items={"a": (4, 3), "b": (3, 2)})
             .batch(0, {"a": 5, "b": 6}, 1.0, 1.1, outcome="fail", base={"b": [0, 1, 0]})  # a stale version
             .final(3, {"a": (4, 3), "b": (3, 2)}))
        report = check(h.history, "eventual")
        self.assertTrue(report["valid"], report)
        self.assertEqual(violations(report), {})

    def test_part_of_a_batch_breaks_atomicity(self):
        h = (Recorder()
             .write(0, "b", 1, 0.0, 0.1, lsn=1)
             .batch(0, {"a": 2, "b": 3}, 0.2, 0.3, outcome="info")
             .read_all(1, 0.4, 0.5, lsn=2, items={"a": (2, 2), "b": (1, 1)})  # a from the batch, b from before it
             .final(2, {"a": (2, 2), "b": (3, 2)}))
        report = check(h.history, "eventual")
        self.assertFalse(report["valid"])
        self.assertEqual(violations(report), {"atomic": 1, "prefix": 1})

    def test_a_failed_batch_shows_nothing(self):
        h = (Recorder()
             .batch(0, {"a": 1, "b": 2}, 0.0, 0.1, outcome="fail", base={"b": [9, 1, 0]})
             .read(1, "a", 0.2, 0.3, lsn=1, item=(1, 1))
             .final(1, {"a": (1, 1)}))
        # The read and the final read both show a value of the failed batch.
        self.assertEqual(violations(check(h.history, "eventual"))["valid"], 2)

    def test_a_conditional_write_over_another_version_is_a_lost_update(self):
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .read(1, "a", 0.2, 0.3, lsn=1, item=(1, 1))
             .write(0, "a", 2, 0.4, 0.5, lsn=2)
             .write(1, "a", 3, 0.6, 0.7, lsn=3, base={"a": [1, 1, 0]})  # should have failed: a is at LSN 2
             .final(3, {"a": (3, 3)}))
        report = check(h.history, "eventual")
        self.assertEqual(violations(report), {"conditional": 1})
        self.assertEqual(report["checks"]["conditional"]["examples"][0]["replaced"], 2)

    def test_a_version_read_before_a_failover_names_another_write_after_it(self):
        # tokyo wrote a=2 at LSN 2 in epoch 0, which epoch 1 (from LSN 1) undid; osaka then wrote a=4 at LSN 2.
        # An if_match on LSN 2, read from tokyo, must not replace a=4, which the worker never saw.
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .write(0, "a", 2, 0.2, 0.3, lsn=2)
             .read(1, "a", 0.4, 0.5, lsn=2, item=(2, 2), region="tokyo")
             .write(2, "a", 4, 1.0, 1.1, lsn=2, region="osaka", epoch=1)
             .write(1, "a", 5, 1.2, 1.3, lsn=3, region="osaka", epoch=1, base={"a": [2, 2, 0]})
             .final(3, {"a": (5, 3)}, epoch=1)
             .failovers({1: 1}, undone=[("tokyo", 0, 2, "a", 2)]))
        self.assertEqual(violations(check(h.history, "session"))["conditional"], 1)

    def test_a_failover_undoes_a_batch_whole(self):
        h = (Recorder()
             .batch(0, {"a": 1, "b": 2}, 0.0, 0.1, lsn=1)
             .write(1, "a", 3, 1.0, 1.1, lsn=1, region="osaka", epoch=1)
             .final(1, {"a": (3, 1)}, epoch=1)
             .failovers({1: 0}, undone=[("tokyo", 0, 1, {"a": 1})]))  # b was left in place
        self.assertEqual(violations(check(h.history, "session"))["atomic"], 1)


class FailoverCheckerTest(unittest.TestCase):
    """Histories where a forced failover started epoch 1 at LSN 1, so LSNs 2 and 3 name different writes in
    epochs 0 (tokyo, cut off and later undone) and 1 (osaka)."""

    def lossy(self):
        return (Recorder()
                .write(0, "a", 1, 0.0, 0.1, lsn=1)
                .write(0, "a", 2, 0.2, 0.3, lsn=2)                       # undone
                .read(0, "a", 0.35, 0.4, lsn=2, item=(2, 2), region="tokyo")  # saw it before it was undone
                .write(0, "b", 3, 0.5, 0.6, lsn=3)                       # undone
                .write(1, "b", 4, 1.0, 1.1, lsn=2, region="osaka", epoch=1)
                .write(1, "a", 5, 1.2, 1.3, lsn=3, region="osaka", epoch=1)
                .read_all(1, 1.4, 1.5, lsn=3, items={"a": (5, 3), "b": (4, 2)}, epoch=1)
                .read(0, "a", 2.0, 2.1, lsn=3, item=(5, 3), region="tokyo", epoch=1)  # tokyo rejoined
                .final(3, {"a": (5, 3), "b": (4, 2)}, epoch=1)
                .final(3, {"a": (5, 3), "b": (4, 2)}, region="osaka", epoch=1)
                .failovers({1: 1}, undone=[("tokyo", 0, 2, "a", 2), ("tokyo", 0, 3, "b", 3)]))

    def test_reused_lsns_are_told_apart_by_epoch_and_the_loss_is_counted_once(self):
        report = check(self.lossy().history, "session")
        self.assertTrue(report["valid"], report)
        # Two acknowledged writes and the read that saw one of them were undone.
        self.assertEqual(report["checks"]["lost"]["violations"], 3)
        self.assertEqual(report["checks"]["prefix"]["violations"], 0)
        # tokyo's client wrote LSN 3 in epoch 0, then read epoch 1's LSN 3, which lacks it: a consequence of the loss.
        self.assertEqual((report["checks"]["session"]["violations"], report["checks"]["session"]["after_loss"]), (0, 1))
        self.assertEqual(report["failovers"], [dict(epoch=1, start=1, writes=2, versions=2, seconds=0.4, since_cut=None)])

    def test_strong_must_lose_nothing_and_bounded_only_within_its_bound(self):
        history = self.lossy().history
        self.assertFalse(check(history, "strong")["valid"])
        self.assertTrue(check(history, "bounded", bound_versions=2)["valid"])
        report = check(history, "bounded", bound_versions=1)
        self.assertFalse(report["valid"])
        self.assertEqual(report["checks"]["bounded"]["examples"][0]["message"],
                         "a failover undid an acknowledged write more versions back than the bound")

    def test_only_a_read_that_reached_the_failover_point_misses_an_undone_write_after_loss(self):
        # Process 0 wrote b at LSN 3, which epoch 1 (started at LSN 2) undid.
        h = (Recorder()
             .write(1, "a", 1, 0.0, 0.1, lsn=1)
             .write(1, "a", 2, 0.2, 0.3, lsn=2)
             .write(0, "b", 3, 0.4, 0.5, lsn=3)
             .read(0, "a", 0.6, 0.7, lsn=1, item=(1, 1), region="virginia")  # behind LSN 2: stale, a violation
             .read(0, "a", 1.0, 1.1, lsn=2, item=(2, 2))                     # lacks only the undone write
             .failovers({1: 2}, undone=[("tokyo", 0, 3, "b", 3)]))
        report = check(h.history, "session")
        self.assertEqual((report["checks"]["session"]["violations"], report["checks"]["session"]["after_loss"]), (1, 1))
        self.assertFalse(report["valid"])

    def test_a_region_that_skipped_writes_at_a_failover_breaks_the_prefix(self):
        # virginia had LSN 1 when epoch 1 started at LSN 2, and claims LSN 3 without LSN 2's write.
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .write(0, "b", 2, 0.2, 0.3, lsn=2)
             .write(1, "c", 3, 1.0, 1.1, lsn=3, region="osaka", epoch=1)
             .read_all(2, 1.2, 1.3, lsn=3, items={"a": (1, 1), "c": (3, 3)}, region="virginia", epoch=1)
             .failovers({1: 2}))
        self.assertEqual(violations(check(h.history, "prefix")), {"prefix": 1})
        self.assertFalse(check(h.history, "prefix")["valid"])

    def test_a_write_kept_twice_after_a_failover_is_invalid(self):
        # The driver retried value 2 in epoch 1 although epoch 1 already had it at LSN 2.
        h = (Recorder()
             .write(0, "a", 1, 0.0, 0.1, lsn=1)
             .write(0, "a", 2, 0.2, None, outcome="info")
             .read(1, "a", 0.5, 0.6, lsn=2, item=(2, 2))
             .read(1, "a", 1.5, 1.6, lsn=3, item=(2, 3), epoch=1)
             .failovers({1: 2}))
        self.assertEqual(check(h.history, "eventual")["checks"]["valid"]["examples"][0]["message"],
                         "a write applied twice")


class NemesisTest(unittest.TestCase):
    def test_skip_needs_a_network_it_can_cut_and_three_regions(self):
        class Account:
            faults = "faults.json"
            regions = ("tokyo", "osaka")
        with self.assertRaisesRegex(ValueError, "three regions"):
            Nemesis(Account(), History(), "skip", 1.0, random.Random(1))
        Account.faults, Account.regions = None, ("tokyo", "osaka", "virginia")
        with self.assertRaisesRegex(ValueError, "faults=True"):
            Nemesis(Account(), History(), "skip", 1.0, random.Random(1))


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
        self.assertEqual(len([e for e in history.events if e.get("process") == "final" and e["f"] == "read_all"]), 6)

    def test_cutting_off_the_write_region_fails_over_and_session_keeps_its_promises(self):
        with tempfile.TemporaryDirectory() as directory:
            account = LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, consistency="session",
                                   rtt_ms={"tokyo/osaka": 10}, auto_failover=2, faults=True)
            with account:
                history = run(account, duration=13, nemesis="partition", interval=5, keys=3, seed=1)
                self.assertEqual(account.write_region(), "osaka")
        report = check(history, "session")
        self.assertTrue(report["valid"], report)
        # tokyo acknowledged writes until its lease ran out (1 s); osaka never received them.
        [failover] = report["failovers"]
        self.assertEqual(failover["epoch"], 1)
        self.assertGreaterEqual(report["checks"]["lost"]["violations"], failover["writes"])
        self.assertLess(failover.get("seconds", 0), 2.0)


if __name__ == "__main__":
    unittest.main()
