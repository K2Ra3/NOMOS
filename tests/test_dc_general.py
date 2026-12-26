from concurrent.futures import ThreadPoolExecutor

import pytest

from octavius.dc.general import Host, MAX_BYTES, Result, Weapon


def echo(_):
    return b"value"


def test_empty_and_seven_slots():
    host = Host()
    assert host.run({}) == ()
    for i in range(7):
        host.mount(Weapon(f"w{i}", echo))
    with pytest.raises(ValueError):
        host.mount(Weapon("extra", echo))
    host.unmount("w2")
    host.mount(Weapon("extra", echo))
    assert [r.name for r in host.run({})] == "w0 w1 w3 w4 w5 w6 extra".split()


def test_operator_controls_visibility_and_binding():
    host = Host(("public", "hidden"))
    def read(view):
        with pytest.raises(TypeError):
            view["public"] = b"x"
        assert list(view) == ["public"]
        return view["public"]
    part = Weapon("first", read, ("public",))
    with pytest.raises(PermissionError):
        host.mount(part)
    host.mount(part, grants=("public", "hidden"))
    for name in ("first", "public"):
        with pytest.raises(ValueError):
            host.mount(Weapon(name, echo))
    host.mount(Weapon("second", lambda v: v["first"] + b"!", ("first",)),
               grants=("first",))
    with pytest.raises(RuntimeError):
        host.unmount("first")
    assert host.run({"public": b"ok", "hidden": b"secret"}) == (
        Result("first", "OK", b"ok"), Result("second", "OK", b"ok!"))
    host.unmount("second")
    host.unmount("first")
    with pytest.raises(KeyError):
        host.unmount("first")


@pytest.mark.parametrize("name", ["later", "self"])
def test_no_forward_or_circular_refs(name):
    with pytest.raises(PermissionError):
        Host().mount(Weapon("self", echo, (name,)), grants=(name,))


@pytest.mark.parametrize("bad", [None, bytearray(), b"!" * (MAX_BYTES + 1), 5])
def test_failure_blocks_only_dependents_and_no_old_results(bad):
    h = Host()
    data = iter([b"ok", bad])
    h.mount(Weapon("a", lambda _: next(data)))
    for src, dst in (("a", "b"), ("b", "c")):
        h.mount(Weapon(dst, echo, (src,)), grants=(src,))
    h.mount(Weapon("d", echo))
    assert all(r.status == "OK" for r in h.run({}))
    for _ in range(2):  # invalid output, then StopIteration
        assert h.run({}) == (Result("a", "FAILED"), Result("b", "BLOCKED"),
                             Result("c", "BLOCKED"), Result("d", "OK", b"value"))


def test_concurrent_and_nested_mutations_fail_fast():
    h = Host()
    def compute(_):
        with pytest.raises(RuntimeError):
            h.run({})
        with pytest.raises(RuntimeError):
            h.mount(Weapon("other", echo))
        with ThreadPoolExecutor(1) as pool, pytest.raises(RuntimeError):
            pool.submit(h.unmount, "a").result(timeout=2)
        return b"done"
    h.mount(Weapon("a", compute))
    assert h.run({}) == (Result("a", "OK", b"done"),)
    h.unmount("a")


def test_frame_validation_before_callbacks():
    seen = []
    h = Host(("x",))
    h.mount(Weapon("a", lambda v: seen.append(v) or b""))
    for inputs in ({}, {"y": b""}, {"x": b"", "z": b""}, {"x": bytearray()},
                   {"x": b"x" * (MAX_BYTES + 1)}):
        with pytest.raises(ValueError):
            h.run(inputs)
    assert seen == []
    assert h.run({"x": bytes(MAX_BYTES)})[0].status == "OK"


@pytest.mark.parametrize("inputs", [("x", "x"), ("",), ("x/y",), ("x",) * 17, []])
def test_bad_schema(inputs):
    with pytest.raises(ValueError):
        Host(inputs)
