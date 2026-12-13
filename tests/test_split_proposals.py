import itertools
import multiprocessing
import pickle
import random
import selectors
import sqlite3
import subprocess
import sys
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, timedelta
from hashlib import sha256
from io import BytesIO
from threading import Barrier, Event

import pytest

from reconcileke import Money
from reconcileke.ingestion import CanonicalAdapter, Normalization
from reconcileke.persistence import (
    OperationConflict, Repository, SchemaError, SplitProposalLimitError, SplitProposalNotFound,
    StaleReconciliation, _proposals, schema,
)
from reconcileke.reconciliation import ReconciliationLimitError
from reconcileke.reconciliation.split import SplitLimits, SplitResult, _BudgetExceeded, reconcile_splits
from test_durable_reconciliation import HEADER, add, gate, policy
from test_reconciliation_reversal import persisted_evidence, seed
from test_split_reconciliation import POLICY, feeds, oracle, objective


CONFIG = b'["config",1,1,"a","b","same","0","4",["10000","500000","25000","100000","128","10000","100000","1000000","1000000"]]\n'
INPUT = ('["input",1,1,1,1,1,2,2,null,"9223372036854775808","KES","2026-01-01T00:00:00.000000+00:00",'
         '"inflow","posted",1,"726f69bff1fd8db1dd19517650603457c5ed8919dac8cfaefd7c7a341b0de500","a","é","left"]\n').encode()


@pytest.mark.parametrize("wide,size,s_hash,e_hash", [
    (False, 147, "cf0d81d4b03d3209226f2ce52b1c2e91e685e098061e927c6f9f8f9ebfb13293",
     "cddbe443ead095ddf570df64ad8aeb3dd20e59b130d5428624695f84bd36e460"),
    (True, 411, "f71fef2d44452095a35b6369a0b725188a3e8b401242b49491db03c4fe2ca218",
     "bde30b99a8819d4696d35df93c5e5366fc1b1d1e35e7c1a375fc7d464b803636"),
])
def test_vectors(tmp_path, wide, size, s_hash, e_hash):
    snapshot = b'["snapshot",1]\n' + (INPUT if wide else b'')
    evidence = b'["evidence",1]\n' + CONFIG + snapshot
    if wide:
        evidence += b'["decision",1,null,0,true,false,false]\n["objective","KES","0",0,"0"]\n'
    assert (len(evidence), sha256(snapshot).hexdigest(), sha256(evidence).hexdigest()) == (size, s_hash, e_hash)
    with Repository(tmp_path / "db") as repo:
        if wide:
            add(repo, ("a", "é", 0, "92233720368547758.08", "posted"))
        r = repo.propose_splits("p", policy(tolerance=0))
        assert (r.evidence_bytes, r.snapshot_digest, r.evidence_digest) == (size, s_hash, e_hash)
        assert repo.split_proposal_groups("p") == repo.split_proposal_members("p") == []
        assert len(repo.split_proposal_inputs("p")) == int(wide)
        repo.verify_integrity()


def test_forced_without_ownership(tmp_path):
    with Repository(tmp_path / "db") as repo:
        add(repo, ("a", "x", 0, 3, "posted"), ("b", "y", 0, 1, "posted"), ("b", "z", 0, 2, "posted"))
        r = repo.propose_splits("p", policy())
        assert r.forced_count == 1 and r.membership_count == 3
        assert repo.propose_splits("p", policy()) == replace(r, replayed=True)
        for table in ("assignments", "participation", "active_reservations", "reversals"):
            assert not repo._db.execute(f"SELECT * FROM reconciliation_{table}").fetchall()
        repo.verify_integrity()


def sample(repo):
    add(repo, ("a", "x", 0, 3, "posted"), ("b", "y", 0, 1, "posted"),
        ("b", "z", 0, 2, "posted"), ("b", "w", 0, 2, "posted"))


def check_stored(repo, operation, left, right, p, size):
    eligible, best, optima = oracle(left, right, p, size)
    possible = frozenset.union(*optima)
    forced = frozenset.intersection(*optima)
    # Earliest feasible group at each identity pivot wins ties.
    def order(group):
        return tuple(tuple(t.reference for t in side) for side in group)

    representative = min(optima, key=lambda assignment: sorted(map(order, assignment)))
    info = repo.split_proposal_details(operation)
    assert {c: objective(o) for c, o in info["objectives"]} == best
    inputs = repo.split_proposal_inputs(operation)
    by_identity = {(t.source.identifier, t.reference): t for t in left + right}
    tx = {r["input_id"]: by_identity[r["source"], r["reference"]] for r in inputs}
    assert len(tx) == len(by_identity)
    groups = repo.split_proposal_groups(operation)
    members = repo.split_proposal_members(operation)
    assert len(groups) == len(eligible)
    ids = {}
    for i, (row, g) in enumerate(zip(groups, sorted(eligible, key=order), strict=True), 1):
        ids[g] = i
        assert row["group_id"] == i
        assert tuple(tuple(tx[m["input_id"]] for m in members if m["group_id"] == i and m["side"] == side)
                     for side in ("left", "right")) == g
        assert (row["settled_minor_units"], row["settled_left_transactions"], row["evidence_score"]) == eligible[g]
        assert row["possible_in_optimum"] is (g in possible)
        assert row["forced_in_every_optimum"] is (g in forced)
        assert row["selected"] is (g in representative)
    for row in inputs:
        t = tx[row["input_id"]]
        choices = {next((g for g in a if t in g[0] + g[1]), None) for a in optima}
        assert row["possible_group_count"] == len(choices - {None})
        assert row["can_be_unmatched"] is (None in choices)
        assert row["membership_ambiguous"] is (len(choices) > 1)
        assert row["participation_ambiguous"] is (None in choices and len(choices) > 1)
        assert row["selected_group_id"] == next((ids[g] for g in representative if t in g[0] + g[1]), None)


def test_independent_oracle(tmp_path, monkeypatch):
    monkeypatch.setattr(SplitResult, "optimal_assignments", lambda self: pytest.fail("enumerated optima"))
    rng = random.Random(73457)
    sequences = [s for n in range(3) for s in itertools.product((1, 2), repeat=n)]
    cases = list(itertools.product(sequences, repeat=2))
    cases.extend([((3,), (1, 2, 2)), ((2, 1, 1), (2,)), ((2, 1), (1, 1, 1))])
    cases.extend(tuple(tuple(rng.choices(range(1, 5), k=3)) for _ in range(2)) for _ in range(40))
    with Repository(tmp_path / "db") as repo:
        entries = [(f"{side}{i}", str(j), rng.randrange(3) if i >= 52 else 0, value, "posted")
                   for i, case in enumerate(cases) for side, seq in zip("ab", case)
                   for j, value in reversed(list(enumerate(seq)))]
        add(repo, *entries)
        ledger = [r.transaction for r in repo.transactions(limit=1000)]
        for i in range(len(cases)):
            p = policy(f"a{i}", f"b{i}")
            size = 3 + i % 2
            repo.propose_splits(str(i), p, max_group_size=size)
            check_stored(repo, str(i), [t for t in ledger if t.source == p.left_source],
                         [t for t in ledger if t.source == p.right_source], p, size)
        assert any(not g["possible_in_optimum"] for g in repo.split_proposal_groups("50"))
        repo.verify_integrity()


def test_wide_currencies_and_permutation(tmp_path):
    amount = "9" * 36 + ".99"
    rows = [f'{feed},"é""\\{i}",2026-01-01T00:00:0{i},{amount},KES,inflow,posted\n'
            for feed in "ab" for i in range(2)]
    rows += ["a,u,2026-01-01T00:00:00,2,USD,inflow,posted\n",
             "b,u,2026-01-01T00:00:00,2,USD,inflow,posted\n",
             "a,e,2026-01-01T00:00:00,1,EUR,inflow,posted\n"]
    for i, values in enumerate((rows, rows[::-1])):
        with Repository(tmp_path / str(i)) as repo:
            result = repo.import_csv(BytesIO((HEADER + "".join(values)).encode()),
                                     CanonicalAdapter(Normalization(UTC, "%Y-%m-%dT%H:%M:%S")), namespace="wide")
            assert result.accepted == len(rows)
            p = replace(policy(), timestamp_tolerance=timedelta.max)
            r = repo.propose_splits("p", p)
            assert r.objectives[0][1].settled_minor_units == 0
            assert r.objectives[1][1].settled_minor_units == 2 * (10**38 - 1)
            assert r.objectives[1][1].evidence_score > 2**63
            assert r.objectives[2][1].settled_minor_units == 200
            ledger = [x.transaction for x in repo.transactions()]
            check_stored(repo, "p", [t for t in ledger if t.source == p.left_source],
                         [t for t in ledger if t.source == p.right_source], p, 4)
            assert repo.propose_splits("again", p).evidence_digest == r.evidence_digest
            repo.verify_integrity()


def test_pages_and_history(tmp_path):
    path = tmp_path / "db"
    with Repository(path) as repo:
        sample(repo)
        receipt = repo.propose_splits("p", policy())
        snapshot = repo.split_proposal_inputs("p")
        groups = repo.split_proposal_groups("p")
        members = repo.split_proposal_members("p")
        assert len(members) == 6 and len(groups) == 2
        for fetch, key, all_rows in ((repo.split_proposal_inputs, "input_id", snapshot),
                                     (repo.split_proposal_groups, "group_id", groups),
                                     (repo.split_proposal_members, "membership_id", members)):
            for limit in (1, 2, 1000):
                seen = []
                while page := fetch("p", after=seen[-1][key] if seen else 0, limit=limit):
                    assert len(page) <= limit
                    seen.extend(page)
                assert seen == all_rows
            for kw in (dict(after=True), dict(after=-1), dict(limit=1001), dict(limit=False), dict(limit=0)):
                with pytest.raises(ValueError):
                    fetch("p", **kw)
        assert repo.split_proposal_members("p", group_id=2, after=4, limit=1) == members[4:5]
        assert repo.split_proposal_members("p", group_id=9) == []
        with pytest.raises(ValueError):
            repo.split_proposal_members("p", group_id=False)
        with pytest.raises(sqlite3.IntegrityError):
            repo._db.execute("DELETE FROM transaction_variants WHERE id=1")
        changed = replace(repo.transactions()[0].transaction, amount=Money(7, "KES"))
        repo._db.execute("UPDATE transaction_variants SET amount_units='700',fingerprint_digest=? WHERE id=1",
                         (changed.fingerprint.digest,))
        add(repo, ("b", "new", 0, 7, "posted"))
        assert repo.reconcile("pair", policy()).confirmed_count == 1
        repo.reverse_assignment("undo", 1, actor="x", reason="test")
        assert repo.reconcile("again", policy()).confirmed_count == 1
    with Repository(path) as repo:
        assert repo.split_proposal_inputs("p") == snapshot
        assert repo.split_proposal_groups("p") == groups
        assert repo.split_proposal_members("p") == members
        assert repo.propose_splits("p", policy()) == replace(receipt, replayed=True)
        assert repo.propose_splits("fresh", policy()).snapshot_size == 3
        repo.verify_integrity()


def test_namespace_and_replay(tmp_path, monkeypatch):
    with Repository(tmp_path / "db") as repo:
        _, owner = seed(repo)
        p = policy()
        original = repo.propose_splits(" p ", p)
        repo.reverse_assignment("undo", owner, actor="x", reason="test")
        assert repo.propose_splits("p", p).snapshot_size == 2
        for name in ("original", "undo", "absent"):
            assert repo.split_proposal_details(name) is None
            for method in (repo.split_proposal_inputs, repo.split_proposal_groups, repo.split_proposal_members):
                with pytest.raises(SplitProposalNotFound):
                    method(name)
        for name in ("original", "undo"):
            with pytest.raises(OperationConflict):
                repo.propose_splits(name, p)
        with pytest.raises(OperationConflict):
            repo.reconcile("p", p)
        with pytest.raises(OperationConflict):
            repo.reverse_assignment("p", owner, actor="x", reason="test")
        for name in ("", "   ", "a\0", "x" * 129):
            with pytest.raises(ValueError):
                repo.propose_splits(name, p)
        with pytest.raises(OperationConflict):
            repo.propose_splits("p", policy(tolerance=4))
        with pytest.raises(OperationConflict):
            repo.propose_splits("p", p, max_group_size=2)
        limits = SplitLimits()
        for field in limits.__slots__:
            with pytest.raises(OperationConflict):
                repo.propose_splits("p", p, limits=replace(limits, **{field: getattr(limits, field) + 1}))
        monkeypatch.setitem(_proposals.CAPS, "inputs", 0)
        monkeypatch.setitem(_proposals.CAPS, "evidence_bytes", 1)
        assert repo.propose_splits(" p ", p) == replace(original, replayed=True)
        repo.verify_integrity()


def test_private_capture(tmp_path):
    with Repository(tmp_path / "db") as repo:
        sample(repo)
        p, limits = policy(), SplitLimits()

        def mutate(stage):
            if stage == "snapshot_acquired":
                object.__setattr__(p.left_source, "identifier", "other")
                object.__setattr__(limits, "max_candidates", 1)

        r = repo.propose_splits("p", p, limits=limits, fault=mutate)
        assert r.candidate_count == 2
        assert repo.propose_splits("p", policy()).replayed
        assert repo.split_proposal_details("p")["configuration"]["limits"]["max_candidates"] == 25000


def publish(path, name, fault):
    with Repository(path) as repo:
        return repo.propose_splits(name, policy(), fault=fault)


@pytest.mark.parametrize("same", [True, False])
def test_competing_publishers(tmp_path, same):
    path = tmp_path / "db"
    with Repository(path) as repo:
        sample(repo)
        barrier = Barrier(2, timeout=15)
        with ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(publish, path, name, lambda s: barrier.wait() if s == "plan_computed" else None)
                       for name in ("a", "a" if same else "b")]
            first, second = [f.result(timeout=20) for f in futures]
        assert first.evidence_digest == second.evidence_digest
        assert first.replayed + second.replayed == int(same)
        assert (first.proposal_id == second.proposal_id) == same
        repo.verify_integrity()


@pytest.mark.parametrize("change", ["reserve", "release", "restore", "phantom", "unrelated", "same_id", "mutate"])
def test_concurrent_snapshot(tmp_path, change):
    path = tmp_path / "db"
    with Repository(path) as repo:
        add(repo, ("a", "l", 0, 1, "posted"), ("b", "r", 0, 1, "posted"))
        if change == "release":
            repo.reconcile("pair", policy())
        ready, resume = Event(), Event()
        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(publish, path, "p", gate("plan_computed", ready, resume))
            try:
                assert ready.wait(10)
                if change == "same_id":
                    receipt = repo.propose_splits("p", policy())
                if change in ("reserve", "restore", "same_id"):
                    repo.reconcile("pair", policy())
                if change in ("release", "restore"):
                    repo.reverse_assignment("undo", 1, actor="x", reason="test")
                if change in ("phantom", "unrelated"):
                    add(repo, ("a" if change == "phantom" else "c", "x", 0, 99, "posted"))
                if change == "mutate":
                    repo._db.execute("UPDATE transaction_variants SET start_line=1 WHERE id=1")
            finally:
                resume.set()
            if change in ("reserve", "release", "phantom", "mutate"):
                with pytest.raises(StaleReconciliation):
                    job.result()
                assert repo.split_proposal_details("p") is None
                assert not repo.propose_splits("p", policy()).replayed
            elif change == "same_id":
                assert job.result() == replace(receipt, replayed=True)
            else:
                assert job.result().forced_count == 1
        repo.verify_integrity()


def test_publication_boundaries(tmp_path, monkeypatch):
    with Repository(tmp_path / "db") as repo:
        sample(repo)
        add(repo, ("a", "界", 0, 99, "posted"))
        reference = repo.propose_splits("base", policy())
        for key, value in (("inputs", 5), ("groups", 2), ("members", 6), ("evidence_bytes", reference.evidence_bytes)):
            for delta in (1, 0, -1):
                name = f"{key}-{delta}"
                with monkeypatch.context() as patch:
                    patch.setitem(_proposals.CAPS, key, value + delta)
                    if delta >= 0:
                        assert repo.propose_splits(name, policy()).evidence_digest == reference.evidence_digest
                    else:
                        with pytest.raises(SplitProposalLimitError) as error:
                            repo.propose_splits(name, policy())
                        assert error.value.resource == key and error.value.observed == value
                        assert repo.split_proposal_details(name) is None
                if delta < 0:
                    assert not repo.propose_splits(name, policy()).replayed
        for field in SplitLimits.__slots__:
            with pytest.raises(ReconciliationLimitError, match=field):
                repo.propose_splits("solver", policy(), limits=replace(SplitLimits(), **{field: 1}))
            assert repo.split_proposal_details("solver") is None
        raised = replace(SplitLimits(), max_candidates=50000, max_memberships=200000, max_search_states=200000)
        assert repo.propose_splits("solver", policy(), limits=raised).possible_count == 2
        repo.verify_integrity()


def test_atomic_faults(tmp_path):
    with Repository(tmp_path / "db") as repo:
        sample(repo)
        for stage in ("snapshot_acquired", "solved", "evidence_prepared", "plan_computed", "writer_acquired",
                      "snapshot_validated", "proposal_created", "audit_started", "inputs_persisted",
                      "groups_persisted", "members_persisted", "decisions_persisted", "objectives_persisted",
                      "audit_committed", "before_commit", "after_commit"):
            def fail(point):
                if stage == point:
                    raise RuntimeError("interrupted")

            with pytest.raises(RuntimeError, match="interrupted"):
                repo.propose_splits("p", policy(), fault=fail)
            repo.verify_integrity()
            assert (repo.split_proposal_details("p") is not None) == (stage == "after_commit")
        assert repo.propose_splits("p", policy()).replayed


@pytest.mark.parametrize("stage", ["before_commit", "after_commit"])
def test_killed_publisher(tmp_path, stage):
    path = tmp_path / "db"
    with Repository(path) as repo:
        sample(repo)
    script = """
from datetime import timedelta
import sys
from reconcileke import TransactionSource
from reconcileke.persistence import Repository
from reconcileke.reconciliation import DirectionRelation, ReconciliationPolicy
def pause(point):
    if point == sys.argv[2]:
        print(point, flush=True)
        sys.stdin.read()
with Repository(sys.argv[1]) as repo:
    repo.propose_splits("p", ReconciliationPolicy(TransactionSource("a"), TransactionSource("b"),
                        DirectionRelation.SAME, timedelta(seconds=5)), fault=pause)
"""
    with subprocess.Popen([sys.executable, "-c", script, str(path), stage], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as proc:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                assert selector.select(15)
                assert proc.stdout.readline().strip() == stage
        finally:
            proc.kill()
            assert proc.wait(timeout=10) != 0
    with Repository(path) as repo:
        repo.verify_integrity()
        assert repo.propose_splits("p", policy()).replayed == (stage == "after_commit")
        repo.verify_integrity()


def test_sql_guards(tmp_path):
    with Repository(tmp_path / "db") as repo:
        sample(repo)
        db = repo._db
        db.execute("PRAGMA recursive_triggers=OFF")

        def probe(stage):
            if stage == "groups_persisted":
                for member in ((1, 1, 1, "right", 1, 1), (1, 1, 1, "left", 1, 99),
                               (1, 1, 99, "left", 1, 1), (1, 1, 1, "left", 0, 1)):
                    with pytest.raises(sqlite3.IntegrityError):
                        db.execute("INSERT INTO split_proposal_members VALUES (?,?,?,?,?,?)", member)
                with pytest.raises(sqlite3.IntegrityError, match="incomplete"):
                    db.execute("INSERT INTO split_proposal_audit(proposal_id,event) VALUES (1,'committed')")
            if stage == "members_persisted":
                with pytest.raises(sqlite3.IntegrityError):
                    db.execute("INSERT OR REPLACE INTO split_proposal_members VALUES (1,99,1,'left',2,1)")

        repo.propose_splits("p", policy(), fault=probe)
        for table in ("split_proposals", "reconciliation_operations",
                      *(f"split_proposal_{t}" for t in ("inputs", "decisions", "groups", "members", "objectives", "audit"))):
            key = db.execute(f"PRAGMA table_info({table})").fetchone()["name"]
            for statement in (f"DELETE FROM {table}", f"UPDATE {table} SET {key}={key}",
                              f"INSERT OR REPLACE INTO {table} SELECT * FROM {table}" if table != "split_proposals"
                              else "INSERT OR REPLACE INTO split_proposals(id,operation_id) VALUES (1,'changed')"):
                with pytest.raises(sqlite3.IntegrityError):
                    db.execute(statement)
            if table != "split_proposals":
                with pytest.raises(sqlite3.OperationalError):
                    db.execute(f"SELECT rowid FROM {table}")
        with pytest.raises(sqlite3.IntegrityError, match="sealed"):
            db.execute("INSERT INTO split_proposal_objectives VALUES (1,'USD','0',0,'0')")
        for values in ("'other','split_proposal',NULL,NULL,1", "'p','reconciliation',1,NULL,NULL",
                       "'bad','split_proposal',NULL,1,1"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(f"INSERT OR REPLACE INTO reconciliation_operations(operation_id,kind,run_id,reversal_id,proposal_id) VALUES ({values})")
        repo.verify_integrity()


@pytest.mark.parametrize("table,action,sql,reason", [
    ("split_proposals", "update", "SET evidence_digest=lower(hex(zeroblob(32)))", "evidence_digest"),
    ("split_proposal_inputs", "update", "SET fingerprint_digest=lower(hex(zeroblob(32)))", "Fingerprint"),
    ("split_proposal_groups", "update", "SET settled_minor_units='4'", "conservation"),
    ("split_proposal_groups", "update", "SET evidence_score='1'", "evidence"),
    ("split_proposal_objectives", "update", "SET settled_minor_units='4'", "objectives"),
    ("split_proposal_decisions", "update", "SET possible_group_count=3,membership_ambiguous=1", "decision"),
    ("split_proposal_members", "update", "SET position=8 WHERE membership_id=1", "membership"),
    ("reconciliation_operations", "delete", "WHERE operation_id='p'", "missing operation"),
])
def test_integrity_corruption(tmp_path, table, action, sql, reason):
    with Repository(tmp_path / "db") as repo:
        sample(repo)
        repo.propose_splits("p", policy())
        db = repo._db
        trigger = f"{table}_no_{action}"
        original = schema._schema(db)[trigger]
        db.execute(f"DROP TRIGGER {trigger}")
        db.execute(f"{'DELETE FROM' if action == 'delete' else 'UPDATE'} {table} {sql}")
        db.execute(original)
        with pytest.raises(SchemaError, match=reason):
            repo.verify_integrity()


def test_mathematical_verification_boundary(tmp_path, monkeypatch):
    # Simulate an incomplete optimizer. A balanced empty projection can be
    # internally consistent even though exhaustive enumeration disproves it.
    with Repository(tmp_path / "db") as repo:
        sample(repo)
        real = _proposals.reconcile_splits

        def incomplete(left, right, p, **kw):
            return real(left, right, p, max_group_size=2, limits=kw["limits"])

        monkeypatch.setattr(_proposals, "reconcile_splits", incomplete)
        assert repo.propose_splits("p", policy()).candidate_count == 0
        repo.verify_integrity()
        ledger = [r.transaction for r in repo.transactions()]
        eligible, best, _ = oracle(ledger[:1], ledger[1:], policy(), 4)
        assert len(eligible) == 2 and next(iter(best.values()))[0] == 300


def test_v3_atomic_upgrade(tmp_path, monkeypatch):
    path = tmp_path / "db"
    migrations = schema.MIGRATIONS
    with monkeypatch.context() as patch:
        patch.setattr(schema, "MIGRATIONS", migrations[:3])
        with Repository(path) as repo:
            original, owner = seed(repo)
            undo = repo.reverse_assignment("undo", owner, actor="x", reason="test")
            again = repo.reconcile("again", policy("b", "c"))
            before = schema._schema(repo._db)
            records = persisted_evidence(repo._db)
            lifecycle = ["reconciliation_" + s for s in ("active_reservations", "reversals", "operations")]
            old = {t: [tuple(r) for r in repo._db.execute(f"SELECT * FROM {t} ORDER BY 1")] for t in lifecycle}
    with monkeypatch.context() as patch:
        fourth = migrations[3]
        broken = replace(fourth, statements=(*fourth.statements, "CREATE TABLE !!!"))
        patch.setattr(schema, "MIGRATIONS", (*migrations[:3], broken))
        with pytest.raises(sqlite3.OperationalError):
            Repository(path)
    with sqlite3.connect(path) as db:
        assert schema._schema(db) == before
        assert persisted_evidence(db) == records
        assert db.execute("SELECT version FROM schema_history ORDER BY 1").fetchall() == [(1,), (2,), (3,)]
        for table, rows in old.items():
            assert db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall() == rows
    with Repository(path) as repo:
        assert repo.reconcile("original", policy()) == replace(original, replayed=True)
        assert repo.reverse_assignment("undo", owner, actor="x", reason="test") == replace(undo, replayed=True)
        assert repo.reconcile("again", policy("b", "c")) == replace(again, replayed=True)
        assert repo.propose_splits("new", policy()).snapshot_size == 1
        assert persisted_evidence(repo._db) == records
        for table in lifecycle[:2]:
            fields = "transaction_id,assignment_id" if table == lifecycle[0] else "*"
            assert [tuple(r) for r in repo._db.execute(f"SELECT {fields} FROM {table} ORDER BY 1")] == old[table]
        repo.verify_integrity()


@pytest.mark.parametrize("ddl", ["DROP TRIGGER split_proposal_members_sealed", "DROP TABLE split_proposal_members"])
def test_v4_required_even_without_proposals(tmp_path, ddl):
    path = tmp_path / "db"
    with Repository(path) as repo:
        repo._db.execute(ddl)
        with pytest.raises(SchemaError):
            repo.verify_integrity()
    with pytest.raises(SchemaError):
        Repository(path)


@pytest.mark.parametrize("protocol", range(pickle.HIGHEST_PROTOCOL + 1))
@pytest.mark.parametrize("cls,base,fields,message", [
    (_BudgetExceeded, ReconciliationLimitError, ("max_transactions", 2),
     "Split settlement limit exceeded: max_transactions"),
    (SplitProposalLimitError, RuntimeError, ("groups", 1, 2), "Split publication groups exceeds 1: 2"),
])
def test_limit_error_pickle(protocol, cls, base, fields, message):
    error = cls(*fields)
    error.context = {"attempt": 2}
    error.add_note("during review")
    restored = pickle.loads(pickle.dumps(error, protocol=protocol))
    assert type(restored) is cls and isinstance(restored, base)
    assert restored.args == error.args == (message,)
    assert str(restored) == message
    assert vars(restored) == vars(error)
    assert restored.__notes__ == ["during review"]


@pytest.mark.parametrize("method", [None, "spawn"], ids=["default", "spawn"])
def test_limit_error_process_pool(method):
    with ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context(method)) as pool:
        future = pool.submit(reconcile_splits, *feeds([1], [1]), POLICY, limits=SplitLimits(max_transactions=1))
        with pytest.raises(ReconciliationLimitError, match="max_transactions") as caught:
            future.result(timeout=30)
        assert (caught.value.resource, caught.value.observed) == ("max_transactions", 2)
        assert pool.submit(pow, 2, 5).result(timeout=30) == 32
