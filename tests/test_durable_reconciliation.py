from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, timedelta
from io import BytesIO
from itertools import product
import json
import random
import selectors
import sqlite3
import subprocess
import sys
from threading import Barrier, Event

import pytest

from reconcileke import TransactionSource
from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import (
    DatabaseBusy, OperationConflict, Repository, StaleReconciliation, schema,
)
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy


HEADER = "source,reference,occurred_at,amount,currency,direction,status\n"


def add(repo, *entries):
    lines = [
        f"{feed},{ref},2026-01-01T00:00:{second:02d},{amount},KES,inflow,{status}\n"
        for feed, ref, second, amount, status in entries
    ]
    return repo.import_csv(BytesIO((HEADER + "".join(lines)).encode()),
                           CanonicalAdapter(Normalization(UTC, "%Y-%m-%dT%H:%M:%S")),
                           namespace="synthetic")


def policy(left="a", right="b", tolerance=5):
    return ReconciliationPolicy(TransactionSource(left), TransactionSource(right),
                                DirectionRelation.SAME, timedelta(seconds=tolerance))


def worker(path, operation, config, fault):
    with Repository(path) as repo:
        return repo.reconcile(operation, config, fault=fault)


def counts(path):
    with sqlite3.connect(path) as db:
        return tuple(db.execute(f"SELECT count(*) FROM reconciliation_{table}").fetchone()[0]
                     for table in ("runs", "assignments", "participation", "ambiguity", "alternatives", "audit"))


def gate(target, entered, release):
    def fault(stage):
        if stage == target:
            entered.set()
            assert release.wait(10)
    return fault


@pytest.mark.parametrize("case", ["same_pair", "partial_overlap", "same_operation", "operation_conflict"])
def test_competing_workers(tmp_path, case):
    path = tmp_path / "compete.sqlite"
    with Repository(path) as repo:
        add(repo, ("a", "a1", 0, 1, "posted"), ("b", "b1", 0, 1, "posted"),
            ("c", "c1", 0, 1, "posted"), ("b", "b2", 0, 2, "posted"),
            ("c", "c2", 0, 2, "posted"))
    barrier = Barrier(2, timeout=10)
    committed = Event()

    def first(stage):
        if stage == "plan_computed":
            barrier.wait()
        if stage == "after_commit":
            committed.set()

    def second(stage):
        if stage == "plan_computed":
            barrier.wait()
            assert committed.wait(10)

    second_operation = "one" if case in ("same_operation", "operation_conflict") else "two"
    second_policy = policy()
    if case == "partial_overlap":
        second_policy = policy("b", "c")
    elif case == "operation_conflict":
        second_policy = policy(tolerance=6)
    with ThreadPoolExecutor(2) as pool:
        a = pool.submit(worker, path, "one", policy(), first)
        b = pool.submit(worker, path, second_operation, second_policy, second)
        assert a.result(timeout=15).confirmed_count == 1
        if case == "same_operation":
            replay = b.result(timeout=15)
            assert replay.replayed and replay.run_id == a.result().run_id
        elif case == "operation_conflict":
            with pytest.raises(OperationConflict):
                b.result(timeout=15)
        else:
            with pytest.raises(StaleReconciliation):
                b.result(timeout=15)
    assert counts(path) == (1, 1, 2, 0, 0, 2)
    with Repository(path) as repo:
        assert repo.reconciliation_details("two") is None
        if case == "partial_overlap":
            assert repo.reconcile("two", second_policy).confirmed_count == 1
            assert counts(path) == (2, 2, 4, 0, 0, 4)
        with pytest.raises(OperationConflict):
            repo.reconcile("one", policy(tolerance=6))
        repo.verify_integrity()


@pytest.mark.parametrize(("entry", "stale", "confirmed", "ambiguous"), [
    (("b", "new", 0, 1, "posted"), True, 1, 0),
    (("b", "new", 2, 1, "posted"), True, 0, 3),
    (("c", "new", 0, 1, "posted"), False, 1, 0),
    (("b", "new", 0, 1, "pending"), False, 1, 0),
])
def test_import_between_compute_and_commit(tmp_path, entry, stale, confirmed, ambiguous):
    path = tmp_path / "insert.sqlite"
    with Repository(path) as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "old", 2, 1, "posted"))
        entered, release = Event(), Event()
        with ThreadPoolExecutor(1) as pool:
            boundary = "plan_computed" if stale else "matching_started"
            result = pool.submit(worker, path, "op", policy(), gate(boundary, entered, release))
            try:
                assert entered.wait(10)
                add(repo, entry)
            finally:
                release.set()
            if stale:
                with pytest.raises(StaleReconciliation):
                    result.result(timeout=10)
                assert counts(path) == (0, 0, 0, 0, 0, 0)
                receipt = repo.reconcile("op", policy())
            else:
                receipt = result.result(timeout=10)
        assert (receipt.confirmed_count, receipt.ambiguous_count) == (confirmed, ambiguous)
        run = repo.reconciliation_details("op")
        assert [a["event"] for a in run["audit"]] == ["started", "committed"]
        if ambiguous:
            assert len(run["alternatives"]) == 2
            assert sum(a["selected"] for a in run["alternatives"]) == 1
        elif stale:
            assert run["assignments"][0]["right_id"] == 3
        repo.verify_integrity()


def mixed(repo):
    add(repo, ("a", "forced", 0, 1, "posted"), ("b", "forced", 0, 1, "posted"),
        ("a", "ambiguous", 0, 2, "posted"), ("b", "option1", 0, 2, "posted"),
        ("b", "option2", 0, 2, "posted"))


def test_reader_during_reservation(tmp_path):
    path = tmp_path / "reader.sqlite"
    with Repository(path, timeout=0) as repo:
        mixed(repo)
        original = repo.transactions()
        entered, release = Event(), Event()
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(worker, path, "op", policy(), gate("participation_reserved", entered, release))
            try:
                assert entered.wait(10)
                assert repo.reconciliation_details("op") is None
                assert counts(path) == (0, 0, 0, 0, 0, 0)
                assert repo.transactions() == original
                with pytest.raises(DatabaseBusy):
                    add(repo, ("c", "next", 0, 1, "posted"))
            finally:
                release.set()
            assert future.result(timeout=10).confirmed_count == 1
        assert counts(path) == (1, 1, 2, 3, 2, 2)
        assert repo.transactions() == original
        repo.verify_integrity()


@pytest.mark.parametrize("boundary", [
    "run_created", "assignment_inserted", "participation_reserved", "ambiguity_persisted",
    "audit_started", "audit_committed", "before_commit", "after_commit",
])
def test_fault_recovery(tmp_path, boundary):
    path = tmp_path / "fault.sqlite"

    def fail(stage):
        if stage == boundary:
            raise RuntimeError(boundary)

    with Repository(path) as repo:
        mixed(repo)
        original = repo.transactions()
        with pytest.raises(RuntimeError, match=boundary):
            repo.reconcile("op", policy(), fault=fail)
    committed = boundary == "after_commit"
    assert counts(path) == ((1, 1, 2, 3, 2, 2) if committed else (0, 0, 0, 0, 0, 0))
    with Repository(path) as repo:
        repo.verify_integrity()
        assert repo.reconcile("op", policy()).replayed is committed
        assert repo.transactions() == original
        repo.verify_integrity()
    assert counts(path) == (1, 1, 2, 3, 2, 2)


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_kill_process_and_recover(tmp_path, boundary):
    path = tmp_path / "crash.sqlite"
    with Repository(path) as repo:
        mixed(repo)
    script = """
import sys
from datetime import timedelta
from reconcileke import TransactionSource
from reconcileke.persistence import Repository
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy
def checkpoint(stage):
    if stage == sys.argv[2]:
        print(stage, flush=True)
        sys.stdin.read()
with Repository(sys.argv[1]) as repo:
    repo.reconcile("op", ReconciliationPolicy(TransactionSource("a"), TransactionSource("b"),
                   DirectionRelation.SAME, timedelta(seconds=5)), fault=checkpoint)
"""
    with subprocess.Popen([sys.executable, "-c", script, str(path), boundary],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as child:
        try:
            with selectors.DefaultSelector() as monitor:
                monitor.register(child.stdout, selectors.EVENT_READ)
                assert monitor.select(10)
                assert child.stdout.readline().strip() == boundary
        finally:
            if child.poll() is None:
                child.kill()
            assert child.wait(timeout=10) != 0
    with Repository(path) as repo:
        repo.verify_integrity()
        assert (repo.reconciliation_details("op") is not None) == (boundary == "after_commit")
        assert repo.reconcile("op", policy()).replayed == (boundary == "after_commit")
        repo.verify_integrity()
    assert counts(path) == (1, 1, 2, 3, 2, 2)


def test_v1_upgrade_and_empty_replay(tmp_path, monkeypatch):
    path = tmp_path / "upgrade.sqlite"
    with monkeypatch.context() as v1:
        v1.setattr(schema, "MIGRATIONS", schema.MIGRATIONS[:1])
        with Repository(path) as repo:
            add(repo, ("a", "left", 0, 1, "posted"))
            original = repo.transactions()
    with Repository(path) as repo:
        assert repo.transactions() == original
        receipt = repo.reconcile("empty", policy())
        assert (receipt.snapshot_size, receipt.objective_count, receipt.confirmed_count) == (1, 0, 0)
        add(repo, ("b", "right", 0, 1, "posted"))
        assert repo.reconcile("empty", policy()).replayed
        assert repo.reconcile("new", policy()).confirmed_count == 1
        no_inputs = repo.reconcile("no-inputs", policy())
        assert (no_inputs.snapshot_size, no_inputs.objective_count) == (0, 0)
        assert repo.reconcile("no-inputs", policy()).replayed
        repo.verify_integrity()
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT version FROM schema_history ORDER BY version").fetchall() == [(1,), (2,), (3,), (4,), (5,)]


def test_database_enforces_cross_side_reservations(tmp_path):
    path = tmp_path / "constraints.sqlite"
    with Repository(path) as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"),
            ("c", "available", 0, 1, "posted"), ("c", "pending", 0, 1, "pending"))
        repo.reconcile("first", policy())

    with sqlite3.connect(path) as db:
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("BEGIN")
        db.execute("""
            INSERT INTO reconciliation_runs (
                id, operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                objective_score, objective_count, confirmed_count, ambiguous_count
            ) SELECT 2, 'forged', configuration, snapshot_digest, snapshot_ids, snapshot_size,
                '0', 1, 1, 0 FROM reconciliation_runs WHERE id = 1
        """)
        db.execute("INSERT INTO reconciliation_assignments VALUES (2, 2, 2, 3, '0')")
        for insert in (
            "INSERT INTO reconciliation_participation VALUES (2, 2)",
            "INSERT OR REPLACE INTO reconciliation_participation VALUES (2, 2)",
            "INSERT INTO reconciliation_assignments VALUES (3, 1, 2, 3, '0')",
        ):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(insert)
        db.execute("INSERT INTO reconciliation_participation VALUES (3, 2)")
        db.execute("INSERT INTO reconciliation_audit(run_id, event) VALUES (2, 'started'), (2, 'committed')")
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.commit()
        db.rollback()
        db.execute("BEGIN")
        db.execute("""
            INSERT INTO reconciliation_runs (
                id, operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                objective_score, objective_count, confirmed_count, ambiguous_count
            ) SELECT 2, 'pending', configuration, snapshot_digest, snapshot_ids, snapshot_size,
                '0', 1, 1, 0 FROM reconciliation_runs WHERE id = 1
        """)
        db.execute("INSERT INTO reconciliation_assignments VALUES (2, 2, 3, 4, '0')")
        with pytest.raises(sqlite3.IntegrityError, match="ineligible"):
            db.execute("INSERT INTO reconciliation_participation VALUES (4, 2)")
        db.rollback()
    assert counts(path) == (1, 1, 2, 0, 0, 2)


def exhaustive(ledger, reserved, spec):
    """Enumerate partner choices and rank whole matchings using integer seconds."""
    left, right, tolerance = spec
    eligible = {i: entry for i, entry in ledger.items()
                if i not in reserved and entry[4] == "posted" and entry[0] in (left, right)}
    options = []
    for a, (feed, _, time, amount, _) in eligible.items():
        if feed == left:
            options.append([(a, None, 0)] + [
                (a, b, tolerance - abs(time - other_time))
                for b, (other_feed, _, other_time, other_amount, _) in eligible.items()
                if other_feed == right and amount == other_amount and abs(time - other_time) <= tolerance
            ])
    matchings = []
    for permutation in product(*options):
        edges = [(a, b, score) for a, b, score in permutation if b is not None]
        if len({b for _, b, _ in edges}) == len(edges):
            matchings.append(((sum(score for _, _, score in edges), len(edges)), frozenset(edges)))
    objective = max(rank for rank, _ in matchings)
    optima = [edges for rank, edges in matchings if rank == objective]
    forced = frozenset.intersection(*optima)
    alternatives = frozenset.union(*optima) - forced
    ambiguous = {
        i: any(all(i not in (a, b) for a, b, _ in matching) for matching in optima)
        for a, b, _ in alternatives for i in (a, b)
    }
    return set(eligible), objective, optima, forced, alternatives, ambiguous


@pytest.mark.parametrize("seed", [*range(497), 975, 2026, 4317])
def test_seeded_history_oracle(tmp_path, seed):
    rng = random.Random(seed)
    path = tmp_path / "oracle.sqlite"
    ledger, runs = {}, {}
    reserved = set()
    specs = [("a", "b", 2), ("b", "c", 2), ("c", "a", 1), ("b", "a", 0)]
    observed = set()

    with Repository(path) as repo, Repository(path) as writer:
        def ingest(feed, time, amount, status="posted"):
            identifier = len(ledger) + 1
            entry = (feed, f"T{identifier}", time, amount, status)
            assert add(writer, entry).accepted == 1
            ledger[identifier] = entry

        def attempt(connection, name, spec, change=None, failure=None):
            if name in runs:
                previous, _, original = runs[name]
                if spec == previous:
                    assert connection.reconcile(name, policy(*spec)) == replace(original, replayed=True)
                    observed.add("replay")
                else:
                    with pytest.raises(OperationConflict):
                        connection.reconcile(name, policy(*spec))
                    observed.add("conflict")
                return

            model = exhaustive(ledger, reserved, spec)

            def checkpoint(stage):
                if stage == "plan_computed" and change is not None:
                    change()
                if stage == failure:
                    raise RuntimeError("injected")

            # Use the oracle's pre- and post-change eligible sets to predict staleness.
            if change is not None:
                original_change = change

                def change():
                    original_change()
                    if model[0] != exhaustive(ledger, reserved, spec)[0]:
                        observed.add("stale")

            try:
                result = connection.reconcile(name, policy(*spec), fault=checkpoint)
            except StaleReconciliation:
                assert model[0] != exhaustive(ledger, reserved, spec)[0]
                assert connection.reconciliation_details(name) is None
                return
            except RuntimeError as exc:
                assert str(exc) == "injected" and failure is not None
                observed.add(failure)
                if failure == "before_commit":
                    assert connection.reconciliation_details(name) is None
                    return
                result = connection.reconcile(name, policy(*spec))
                assert result.replayed
            assert model[0] == exhaustive(ledger, reserved, spec)[0]
            runs[name] = (spec, model, result)
            _, _, _, forced, _, _ = model
            reserved.update(i for a, b, _ in forced for i in (a, b))
            assert result.confirmed_count == len(forced)

        def check():
            assignment_count = ambiguity_count = alternative_count = 0
            for name, (spec, expected, receipt) in runs.items():
                eligible, objective, optima, forced, alternatives, ambiguous = expected
                run = repo.reconciliation_details(name)
                assert json.loads(run["snapshot_ids"]) == sorted(eligible)
                assert (receipt.operation_id, receipt.run_id, receipt.snapshot_digest, receipt.snapshot_size) == (
                    name, run["id"], run["snapshot_digest"], len(eligible),
                )
                assert (receipt.objective_score, receipt.objective_count) == (objective[0] * 1_000_000, objective[1])
                assert (receipt.confirmed_count, receipt.ambiguous_count) == (len(forced), len(ambiguous))
                assert (int(run["objective_score"]), run["objective_count"]) == (objective[0] * 1_000_000, objective[1])

                def edges(rows):
                    assert all(int(r["score"]) % 1_000_000 == 0 for r in rows)
                    return {(r["left_id"], r["right_id"], int(r["score"]) // 1_000_000) for r in rows}

                assert edges(run["assignments"]) == forced
                assert edges(run["alternatives"]) == alternatives
                assert forced | edges([r for r in run["alternatives"] if r["selected"]]) in optima
                assert {r["transaction_id"]: r["can_be_unmatched"] for r in run["ambiguity"]} == ambiguous
                assert all(ledger[r["transaction_id"]][0] == spec[r["side"] == "right"] for r in run["ambiguity"])
                assert [r["event"] for r in run["audit"]] == ["started", "committed"]
                assignment_count += len(forced)
                ambiguity_count += len(ambiguous)
                alternative_count += len(alternatives)
            assert counts(path) == (len(runs), assignment_count, len(reserved), ambiguity_count,
                                    alternative_count, 2 * len(runs))
            with sqlite3.connect(path) as raw:
                assert {row[0] for row in raw.execute(
                    "SELECT transaction_id FROM reconciliation_participation"
                )} == reserved
            repo.verify_integrity()

        ingest("a", 0, 1)
        ingest("b", 1, 1)
        attempt(repo, "stale", specs[0], lambda: ingest("b", 0, 1))
        attempt(repo, "stale", specs[0], failure="before_commit")
        attempt(repo, "stale", specs[0], failure="after_commit")
        attempt(repo, "stale", specs[0])
        attempt(repo, "stale", specs[1])
        for index in range(28):
            name = f"op-{rng.randrange(9)}"
            spec = rng.choice(specs)
            action = rng.randrange(6)
            if action < 2:
                ingest(rng.choice("abc"), rng.randrange(4), rng.randint(1, 3),
                       rng.choice(["posted", "posted", "pending"]))
            elif action == 2:
                attempt(repo, name, spec, lambda: ingest(rng.choice("abc"), rng.randrange(4), 1))
            elif action == 3:
                attempt(repo, name, spec, lambda: attempt(writer, f"other-{index}", rng.choice(specs)))
            else:
                attempt(repo, name, spec, failure=rng.choice([None, "before_commit", "after_commit"]))
            check()
        assert {"stale", "before_commit", "after_commit", "conflict", "replay"} <= observed


def test_later_assignment_failure_rolls_back_earlier_completed_pair(tmp_path):
    path = tmp_path / "later.sqlite"
    reservations = 0

    def fail_on_third_reservation(stage):
        nonlocal reservations
        if stage == "participation_reserved":
            reservations += 1
            if reservations == 3:
                raise RuntimeError("later assignment")

    with Repository(path) as repo:
        add(repo, ("a", "a1", 0, 1, "posted"), ("b", "b1", 0, 1, "posted"),
            ("a", "a2", 0, 2, "posted"), ("b", "b2", 0, 2, "posted"))
        with pytest.raises(RuntimeError, match="later assignment"):
            repo.reconcile("both", policy(), fault=fail_on_third_reservation)
        assert counts(path) == (0, 0, 0, 0, 0, 0)
        assert repo.reconcile("both", policy()).confirmed_count == 2
        assert counts(path) == (1, 2, 4, 0, 0, 2)
        repo.verify_integrity()


@pytest.mark.parametrize("field", ["timestamp_tolerance", "source_identifier", "max_transactions"])
def test_mutable_configuration_cannot_change_captured_operation(tmp_path, field):
    from reconcileke.reconciliation import ReconciliationLimits

    path = tmp_path / "mutable.sqlite"
    config = policy(tolerance=0)
    limits = ReconciliationLimits()
    with Repository(path) as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("a", "second", 0, 2, "posted"),
            ("b", "right", 2, 1, "posted"))

        def mutate(stage):
            if stage != "snapshot_acquired":
                return
            if field == "timestamp_tolerance":
                object.__setattr__(config, field, timedelta(seconds=5))
            elif field == "source_identifier":
                object.__setattr__(config.left_source, "identifier", "replacement")
            else:
                object.__setattr__(limits, field, 1)

        result = repo.reconcile("op", config, limits=limits, fault=mutate)
        assert (result.snapshot_size, result.confirmed_count) == (3, 0)
        assert repo.reconcile("op", policy(tolerance=0)) == replace(result, replayed=True)
        repo.verify_integrity()


@pytest.mark.parametrize("attack", ["terminal_first", "missing_assignment"])
def test_sql_cannot_seal_inconsistent_run(tmp_path, attack):
    path = tmp_path / "seal.sqlite"
    with Repository(path):
        pass
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA foreign_keys = ON")
        expected = int(attack == "missing_assignment")
        db.execute("""
            INSERT INTO reconciliation_runs (
                id, operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                objective_score, objective_count, confirmed_count, ambiguous_count
            ) VALUES (1, 'raw', '{}', ?, '[]', 0, '0', ?, ?, 0)
        """, ("0" * 64, expected, expected))
        if expected:
            db.execute("INSERT INTO reconciliation_audit(run_id, event) VALUES (1, 'started')")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO reconciliation_audit(run_id, event) VALUES (1, 'committed')")
            if not expected:
                db.execute("INSERT INTO reconciliation_audit(run_id, event) VALUES (1, 'started')")
            db.commit()
        db.rollback()
    assert counts(path) == (0, 0, 0, 0, 0, 0)


@pytest.mark.parametrize("statement", [
    "UPDATE transaction_variants SET status = 'pending' WHERE id = 1",
    "UPDATE import_batches SET status = 'failed' WHERE id = 1",
    """INSERT OR REPLACE INTO import_batches
       SELECT id, namespace, content_digest, configuration, 'failed', started_at, finished_at
       FROM import_batches WHERE id = 1""",
    """INSERT OR REPLACE INTO transaction_variants (
       id, identity_id, batch_id, record_number, start_line, end_line, accepted_id, amount_units,
       currency, occurred_at, direction, status, fingerprint_version, fingerprint_digest)
       SELECT id, identity_id, batch_id, record_number, start_line, end_line, accepted_id, amount_units,
              currency, occurred_at, direction, 'pending', fingerprint_version, fingerprint_digest
       FROM transaction_variants WHERE id = 1""",
])
def test_sql_cannot_make_committed_participation_ineligible(tmp_path, statement):
    path = tmp_path / "eligibility.sqlite"
    with Repository(path) as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"))
        repo.reconcile("op", policy())
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA foreign_keys = ON")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(statement)
        db.rollback()
    with Repository(path) as repo:
        repo.verify_integrity()


def test_all_small_graph_optima_project_after_reserving_forced_edges():
    from reconcileke.reconciliation._matching import _solve

    pairs = tuple(product(range(2), range(3)))

    def enumerate_optima(weights):
        ranked = []
        for choices in product(range(-1, 3), repeat=2):
            matching = frozenset((a, b) for a, b in enumerate(choices) if b >= 0)
            if len({b for _, b in matching}) == len(matching) and matching <= weights.keys():
                ranked.append(((sum(weights[edge] for edge in matching), len(matching)), matching))
        best = max(rank for rank, _ in ranked)
        return {matching for rank, matching in ranked if rank == best}

    for labels in product((None, 0, 1), repeat=len(pairs)):
        weights = {edge: weight for edge, weight in zip(pairs, labels) if weight is not None}
        before = enumerate_optima(weights)
        forced = frozenset.intersection(*before)
        assert _solve([(a, b, w) for (a, b), w in weights.items()], 1000).forced == forced
        residual = {
            (a, b): w for (a, b), w in weights.items()
            if all(a != left and b != right for left, right in forced)
        }
        after = enumerate_optima(residual)
        assert after == {matching - forced for matching in before}
        result = _solve([(a, b, w) for (a, b), w in residual.items()], 1000)
        assert result.possible == frozenset.union(*after)
        assert result.forced == frozenset()


@pytest.mark.parametrize("change", ["overlap", "import", "policy"])
def test_ambiguity_is_conditional_on_eligible_graph(tmp_path, change):
    path = tmp_path / "successive.sqlite"
    with Repository(path) as repo:
        # Optimum contains one forced pair and one pair from the two-way tie.
        add(repo, ("a", "forced", 0, 2, "posted"), ("b", "forced", 0, 2, "posted"),
            ("a", "tie", 2, 1, "posted"), ("b", "early", 1, 1, "posted"),
            ("b", "late", 3, 1, "posted"))
        before = repo.reconcile("before", policy(tolerance=1))
        assert (before.confirmed_count, before.ambiguous_count) == (1, 3)
        evidence = repo.reconciliation_details("before")
        repeat = repo.reconcile("fresh-operation", policy(tolerance=1))
        assert (repeat.confirmed_count, repeat.ambiguous_count) == (0, 3)
        current_policy = policy(tolerance=1)
        if change == "overlap":
            add(repo, ("c", "other", 1, 1, "posted"))
            assert repo.reconcile("overlap", policy("b", "c", 0)).confirmed_count == 1
            expected = {(3, 5)}
        elif change == "import":
            # This newly supplied exact-timestamp candidate beats both historical possibilities.
            add(repo, ("b", "exact", 2, 1, "posted"))
            expected = {(3, 6)}
        else:
            # A new policy can remove both previous alternatives, even without any ledger change.
            current_policy = policy(tolerance=0)
            expected = set()
        after = repo.reconcile("changed-problem", current_policy)
        assignments = repo.reconciliation_details("changed-problem")["assignments"]
        assert {(item["left_id"], item["right_id"]) for item in assignments} == expected
        assert after.confirmed_count == len(expected)
        assert repo.reconcile("before", policy(tolerance=1)) == replace(before, replayed=True)
        assert repo.reconciliation_details("before") == evidence
        repo.verify_integrity()


@pytest.mark.parametrize("boundary", ["snapshot_query", "matching_started", "plan_computed", "begin_immediate"])
def test_phantom_at_snapshot_boundaries(tmp_path, boundary):
    path = tmp_path / "phantom.sqlite"
    with Repository(path) as repo, Repository(path) as writer:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "old", 2, 1, "posted"))
        inserted = []

        def insert():
            inserted.append(add(writer, ("b", "new", 0, 1, "posted")).accepted)

        def fault(stage):
            if stage == boundary:
                insert()

        def trace(statement):
            if boundary == "snapshot_query" and "SELECT v.id, v.identity_id" in statement and not inserted:
                insert()
            if boundary == "begin_immediate" and statement == "BEGIN IMMEDIATE" and not inserted:
                insert()

        repo._db.set_trace_callback(trace)
        try:
            with pytest.raises(StaleReconciliation):
                repo.reconcile("op", policy(), fault=fault)
        finally:
            repo._db.set_trace_callback(None)
        assert inserted == [1]
        assert counts(path) == (0, 0, 0, 0, 0, 0)
        assert repo.reconcile("op", policy()).confirmed_count == 1
        assert repo.reconciliation_details("op")["assignments"][0]["right_id"] == 3
        repo.verify_integrity()


@pytest.mark.parametrize(("field", "value"), [
    ("status", "pending"), ("amount_units", "300"), ("currency", "USD"),
    ("direction", "outflow"), ("occurred_at", "2026-01-01T00:00:01.000000+00:00"),
    ("source", "c"), ("reference", "renamed"),
])
def test_selected_row_input_mutation_is_stale(tmp_path, field, value):
    path = tmp_path / "row-change.sqlite"
    with Repository(path) as repo, sqlite3.connect(path) as raw:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"))
        table = "source_identities" if field in ("source", "reference") else "transaction_variants"
        original = raw.execute(f"SELECT {field} FROM {table} WHERE id = 2").fetchone()[0]

        def change(stage):
            if stage == "plan_computed":
                raw.execute(f"UPDATE {table} SET {field} = ? WHERE id = 2", (value,))
                raw.commit()

        with pytest.raises(StaleReconciliation):
            repo.reconcile("op", policy(), fault=change)
        assert repo.reconciliation_details("op") is None
        raw.execute(f"UPDATE {table} SET {field} = ? WHERE id = 2", (original,))
        raw.commit()
        repo.verify_integrity()


@pytest.mark.parametrize("empty", [False, True])
def test_concurrent_retries_after_commit_without_acknowledgement(tmp_path, empty):
    path = tmp_path / "ack.sqlite"
    with Repository(path) as repo:
        if not empty:
            mixed(repo)
    committed, release = Event(), Event()
    ready = Barrier(2, timeout=10)

    def lost(stage):
        if stage == "after_commit":
            committed.set()
            assert release.wait(10)
            raise RuntimeError("lost acknowledgement")

    def retry():
        with Repository(path) as repo:
            assert repo._db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            ready.wait()
            return repo.reconcile("op", policy())

    with ThreadPoolExecutor(3) as pool:
        original = pool.submit(worker, path, "op", policy(), lost)
        try:
            assert committed.wait(10)
            pending = [pool.submit(retry) for _ in range(2)]
            first, second = (future.result(timeout=10) for future in pending)
            assert first == second
            assert first.replayed and first.confirmed_count == int(not empty)
            with Repository(path) as repo:
                with pytest.raises(OperationConflict):
                    repo.reconcile("op", policy(tolerance=4))
                repo.verify_integrity()
        finally:
            release.set()
        with pytest.raises(RuntimeError, match="lost acknowledgement"):
            original.result(timeout=10)
    assert counts(path) == ((1, 0, 0, 0, 0, 2) if empty else (1, 1, 2, 3, 2, 2))


def test_interrupted_v2_migration_rolls_back_and_retries(tmp_path, monkeypatch):
    path = tmp_path / "migrate.sqlite"
    v1, v2 = schema.MIGRATIONS[:2]
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", (v1,))
        with Repository(path) as repo:
            mixed(repo)
            originals = repo.transactions()
        interrupted = schema.Migration((*v2.statements, "CREATE TABLE !!!"), v2.required_objects)
        patch.setattr(schema, "MIGRATIONS", (v1, interrupted))
        with pytest.raises(sqlite3.OperationalError):
            Repository(path)
        with sqlite3.connect(path) as raw:
            assert raw.execute("SELECT version FROM schema_history").fetchall() == [(1,)]
            assert not raw.execute("SELECT 1 FROM sqlite_schema WHERE name LIKE 'reconciliation_%'").fetchall()
            assert raw.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    with Repository(path) as repo:
        assert repo.transactions() == originals
        assert repo.reconcile("op", policy()).confirmed_count == 1
        repo.verify_integrity()


def test_narrower_policy_can_force_a_previously_optional_edge(tmp_path):
    path = tmp_path / "policy-change.sqlite"
    entries = (
        ("a", "a0", 0, 1, "posted"), ("a", "a1", 1, 1, "posted"),
        ("b", "b0", 1, 1, "posted"), ("b", "b1", 2, 1, "posted"), ("b", "b2", 2, 1, "posted"),
    )
    ledger = dict(enumerate(entries, 1))
    with Repository(path) as repo:
        add(repo, *entries)
        _, _, wide_optima, wide_forced, wide_optional, _ = exhaustive(ledger, set(), ("a", "b", 2))
        _, _, _, narrow_forced, _, _ = exhaustive(ledger, set(), ("a", "b", 0))
        assert len(wide_optima) == 4 and not wide_forced
        assert narrow_forced == {(2, 3, 0)}
        assert (2, 3) in {(a, b) for a, b, _ in wide_optional}
        assert repo.reconcile("wide", policy(tolerance=2)).confirmed_count == 0
        assert repo.reconcile("narrow", policy(tolerance=0)).confirmed_count == 1
        confirmed, = repo.reconciliation_details("narrow")["assignments"]
        assert (confirmed["left_id"], confirmed["right_id"]) == (2, 3)
        repo.verify_integrity()


def test_sql_reconciliation_records_and_foreign_keys_on_reopen(tmp_path):
    path = tmp_path / "readonly-records.sqlite"
    with Repository(path) as repo:
        mixed(repo)
        repo.reconcile("op", policy())

    with Repository(path) as reopened:
        db = reopened._db
        assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        for table, field in (
            ("runs", "configuration"), ("assignments", "score"), ("participation", "assignment_id"),
            ("ambiguity", "side"), ("alternatives", "selected"), ("audit", "occurred_at"),
        ):
            name = f"reconciliation_{table}"
            for statement in (f"UPDATE {name} SET {field} = {field}", f"DELETE FROM {name}"):
                with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                    db.execute(statement)
        for statement in (
            "INSERT INTO reconciliation_audit(run_id, event) VALUES (1, 'failed')",
            "INSERT OR REPLACE INTO reconciliation_audit(run_id, event) VALUES (1, 'committed')",
            "INSERT INTO reconciliation_audit(run_id, event) VALUES (1, 'started')",
            "INSERT INTO reconciliation_audit(run_id, event) VALUES (999, 'started')",
        ):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(statement)

        db.execute("BEGIN")
        try:
            db.execute("""
                INSERT INTO reconciliation_runs (
                    id, operation_id, configuration, snapshot_digest, snapshot_ids, snapshot_size,
                    objective_score, objective_count, confirmed_count, ambiguous_count
                ) SELECT 2, 'uncommitted', configuration, snapshot_digest, snapshot_ids, snapshot_size,
                    '0', 0, 0, 0 FROM reconciliation_runs WHERE id = 1
            """)
            for statement in (
                "INSERT INTO reconciliation_assignments VALUES (2, 2, 3, 3, '0')",
                "INSERT INTO reconciliation_assignments VALUES (2, 2, 3, 999, '0')",
                "INSERT INTO reconciliation_participation VALUES (4, 1)",
                "INSERT INTO reconciliation_participation VALUES (4, 999)",
            ):
                with pytest.raises(sqlite3.IntegrityError):
                    db.execute(statement)
            with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
                db.commit()
        finally:
            db.rollback()
        reopened.verify_integrity()


@pytest.mark.parametrize(("column", "value"), [("fingerprint_version", 2), ("fingerprint_digest", "0" * 64)])
def test_reconciliation_still_verifies_each_input_fingerprint(tmp_path, column, value):
    from reconcileke.persistence import SchemaError

    path = tmp_path / "fingerprint.sqlite"
    with Repository(path) as repo:
        add(repo, ("a", "left", 0, 1, "posted"), ("b", "right", 0, 1, "posted"))
        with sqlite3.connect(path) as raw:
            original = raw.execute(f"SELECT {column} FROM transaction_variants WHERE id = 2").fetchone()[0]
            raw.execute(f"UPDATE transaction_variants SET {column} = ? WHERE id = 2", (value,))
        with pytest.raises(SchemaError, match="Fingerprint mismatch"):
            repo.reconcile("op", policy())
        assert counts(path) == (0, 0, 0, 0, 0, 0)
        with sqlite3.connect(path) as raw:
            raw.execute(f"UPDATE transaction_variants SET {column} = ? WHERE id = 2", (original,))
        assert repo.reconcile("op", policy()).confirmed_count == 1
        repo.verify_integrity()
