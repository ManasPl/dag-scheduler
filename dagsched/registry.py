"""Loads every DAG object from the Python files in the dags folder."""

import importlib.util
import sys
from pathlib import Path

from dagsched.dag import DAG, DagError


def load_dags(folder: str | Path) -> dict[str, DAG]:
    dags: dict[str, DAG] = {}
    for path in sorted(Path(folder).glob("*.py")):
        if path.name.startswith("_"):
            continue
        mod_name = f"dags_{path.stem}"
        spec = importlib.util.spec_from_file_location(mod_name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
        for obj in vars(mod).values():
            if isinstance(obj, DAG):
                obj.validate()
                if obj.name in dags:
                    raise DagError(f"DAG {obj.name!r} defined twice")
                dags[obj.name] = obj
    return dags
