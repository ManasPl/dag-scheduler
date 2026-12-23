"""The daily run of my job match engine (github.com/ManasPl/job-match-engine).

Each job board is collected in its own task, so the three run in parallel on different
workers and one board being down doesn't block the others' retries. Then postings are
ranked and a dated report is written. The report replaces any earlier file for the same
date, so a retried or repeated task gives the same result (KNOWLEDGE.md section 7).

Set JOB_ENGINE_DIR if the job engine isn't next to this repo.
"""

import os
from pathlib import Path

from dagsched.dag import DAG

ENGINE = Path(os.environ.get("JOB_ENGINE_DIR", Path(__file__).resolve().parents[2] / "job-match-engine"))
PY = os.environ.get("JOB_ENGINE_PYTHON") or (
    str(ENGINE / ".venv" / "bin" / "python") if (ENGINE / ".venv").exists() else "python"
)

# Only defined where the job engine is checked out (not in the Docker demo, for example).
if (ENGINE / "app" / "cli.py").exists():
    # 01:30 UTC is 07:00 in India (IST, UTC+5:30), before the working day starts.
    dag = DAG(
        "job_engine_daily",
        schedule="30 1 * * *",
        description="Collect postings from 3 job boards in parallel, rank them, write the daily report",
    )

    boards = [
        dag.shell(
            f"collect_{ats}",
            f"{PY} -m app.cli collect --ats {ats}",
            cwd=str(ENGINE),
            retries=3,
            retry_delay=30,
            timeout=600,
        )
        for ats in ("greenhouse", "lever", "ashby")
    ]
    dag.shell(
        "rank_and_report",
        f'{PY} -m app.cli report --date "$DAGSCHED_LOGICAL_DATE"',
        cwd=str(ENGINE),
        upstream=boards,
        retries=2,
        retry_delay=10,
        timeout=300,
    )
