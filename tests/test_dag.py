import pytest

from dagsched.dag import DAG, DagError, backoff


def test_cycle_is_rejected_with_the_path():
    d = DAG("loop")
    d.shell("a", "true", upstream=["c"])
    d.shell("b", "true", upstream=["a"])
    d.shell("c", "true", upstream=["b"])
    with pytest.raises(DagError, match=r"cycle a -> c -> b -> a"):
        d.validate()


def test_unknown_upstream_and_duplicates():
    d = DAG("x")
    d.shell("a", "true", upstream=["missing"])
    with pytest.raises(DagError, match="unknown upstream task 'missing'"):
        d.validate()
    with pytest.raises(DagError, match="duplicate task"):
        d.shell("a", "true")


@pytest.mark.parametrize("kw", [{"schedule": "every day"}, {"max_active_runs": 0}])
def test_bad_dag_settings(kw):
    with pytest.raises(DagError):
        DAG("x", **kw)


def test_bad_names_and_task_settings():
    with pytest.raises(DagError):
        DAG("Bad Name")
    d = DAG("x")
    with pytest.raises(DagError):
        d.shell("t", "true", timeout=0)
    with pytest.raises(DagError):
        d.shell("u", "true", retries=-1)


def test_levels_are_longest_chain():
    d = DAG("x")
    d.shell("a", "true")
    d.shell("b", "true", upstream=["a"])
    d.shell("c", "true", upstream=["a", "b"])
    d.shell("d", "true")
    assert d.levels() == {"a": 0, "b": 1, "c": 2, "d": 0}


def test_decorator_and_spec():
    d = DAG("x")

    @d.task(retries=3)
    def a(ctx):
        pass

    @d.task(upstream=[a])
    def b(ctx):
        pass

    d.validate()
    spec = {t["id"]: t for t in d.spec()}
    assert spec["b"]["upstream"] == ["a"] and spec["a"]["retries"] == 3 and spec["a"]["kind"] == "python"


def test_backoff_doubles_and_caps():
    assert [backoff(10, 300, n) for n in range(1, 7)] == [10, 20, 40, 80, 160, 300]
