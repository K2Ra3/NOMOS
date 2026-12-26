import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from octavius.dc.authority import Authority
from octavius.dc.store import Store


@pytest.fixture
def domain(tmp_path):
    return Authority(tmp_path / "policy", create=True)


def test_knowledge_and_old_retries(tmp_path, domain):
    s = Store(tmp_path / "s", domain, create=True)
    old = s.put("price", b"1", source="sample", expected=0)
    current = s.put("price", b"2", source="sample", expected=1)
    note = s.put("review", "历史样本".encode(), source="analyst", kind="note",
                 expected=0, parents=(old,))
    s = Store(tmp_path / "s", domain)
    assert s.search("历史")[0][1].ref == note
    assert s.search("历史", after=3) == []
    assert s.read(note).parents == (old,)
    assert s.latest("price").ref == current
    assert s.put("price", b"1", source="sample", expected=0) == old
    assert s.read(old).data == b"1"
    with pytest.raises(ValueError):
        s.put("price", b"3", source="sample", expected=0)
    with pytest.raises(ValueError):
        s.put("price", b"3", source="sample", expected=4)


def test_bounded_and_linked(tmp_path, domain):
    s = Store(tmp_path / "s", domain, create=True, quota=3)
    ref = s.put("a", b"aaa", source="test", expected=0)
    before = s.verify()
    with pytest.raises(OverflowError):
        s.put("b", b"x", source="test", expected=0)
    with pytest.raises(ValueError):
        s.put("b", b"x", kind="note", source="test", expected=0)
    with pytest.raises(ValueError):
        s.read(replace(ref, digest="x"*64))
    other = Store(tmp_path / "other", domain, create=True)
    other.put("a", b"aaa", source="test", expected=0)
    with pytest.raises(ValueError):
        other.put("b", b"x", parents=(ref,), source="test", expected=0)
    assert s.verify() == before


def test_racing_publishers(tmp_path, domain):
    s = Store(tmp_path / "s", domain, create=True)
    barrier = Barrier(8)
    def race(i):
        barrier.wait(timeout=5)
        try:
            return s.put("a", bytes([i]), source="race", expected=0)
        except ValueError as e:
            assert "conflict" in str(e)
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(race, range(8)))
    assert [r for r in results if r] == [s.latest("a").ref]
    s.verify()


def test_verified_recovery_no_overwrite(tmp_path, domain):
    s = Store(tmp_path / "s", domain, create=True)
    ref = s.put("a", b"hello", source="x", expected=0)
    archive = tmp_path / "copy"
    tip = s.backup(archive)
    s.put("a", b"new", source="x", expected=1)
    with pytest.raises(FileExistsError):
        s.backup(archive)
    with pytest.raises(ValueError):
        Store.restore(archive, tmp_path / "bad", domain, expected_tip=s.verify())
    with pytest.raises(FileExistsError):
        Store.restore(archive, tmp_path / "s", domain, expected_tip=tip)
    copy = Store.restore(archive, tmp_path / "recovered", domain, expected_tip=tip)
    assert copy.latest("a").ref == ref
    assert s.latest("a").data == b"new"
    with pytest.raises(PermissionError):
        Store(tmp_path / "s", Authority(tmp_path / "wrong", create=True))


@pytest.mark.parametrize("query", [
    "DELETE FROM records WHERE seq=1", "UPDATE records SET data=x'00' WHERE seq=1",
    "UPDATE meta SET total=0", "UPDATE records SET source='modified'"])
def test_tampering_blocks_reopen(tmp_path, domain, query):
    s = Store(tmp_path / "s", domain, create=True)
    ref = s.put("a", b"1", source="origin", expected=0)
    s.put("b", b"2", source="x", expected=0, parents=(ref,))
    with sqlite3.connect(tmp_path / "s/records.db") as db:
        db.execute(query)
    with pytest.raises(ValueError):
        Store(tmp_path / "s", domain)
