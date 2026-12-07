from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import select, text

from . import models as m
from .transport import ConnectionLost, step


def lock_execution(db):
    # Both normal runs and rollbacks serialize modifications to the shared lab inventory.
    if db.get_bind().dialect.name == "postgresql":
        db.execute(text("SELECT pg_advisory_xact_lock(24003)"))
    else:
        db.execute(text("BEGIN IMMEDIATE"))


def execute_host(host, version):
    events = []
    for operation in ["probe", *version.manifest["steps"]]:
        try:
            code = step(host, operation, version.project_id, version.manifest["release"])
            status = "ok" if code == 0 else "failed"
        except ConnectionLost:
            code, status = None, "unreachable"
        events.append(m.StepResult(host=host, step=operation, exit_code=code,
                                   status=status, occurred_at=m.now()))
        if status != "ok":
            break
    return events


def execute(db, plan, source=None):
    existing = db.scalar(select(m.Run).where(m.Run.plan_id == plan.id))
    if existing is not None:
        return existing
    version = db.get(m.Version, plan.version_id)
    run = m.Run(plan_id=plan.id, status="ok", source_run_id=source)
    db.add(run)
    db.flush()
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(execute_host, host, version) for host in plan.hosts]
        for future in futures:
            for event in future.result():
                event.run_id = run.id
                db.add(event)
                if event.status != "ok":
                    run.status = "failed"
    db.commit()
    return run


def report(db, run):
    plan = db.get(m.Plan, run.plan_id)
    events = db.scalars(select(m.StepResult).where(m.StepResult.run_id == run.id)
                        .order_by(m.StepResult.occurred_at, m.StepResult.id)).all()
    return {"id": run.id, "plan": plan, "source_run_id": run.source_run_id,
            "status": run.status, "events": events}

