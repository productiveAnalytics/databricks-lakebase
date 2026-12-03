"""Lakebase Autoscaling environment setup for courses that want to query both
Spark/Delta and Lakebase Postgres from demo cells.

Provisions a per-learner Lakebase project, mints an OAuth credential, opens
a psycopg connection, seeds the UC Delta source rows into a Postgres table,
and warms up the endpoint so the first demo query does not pay the scale-
from-zero cost.

Call AFTER setup_demo_environment(...) so the UC catalog/schema/table exist
to seed from. Reads the `lakebase:` block from the same config.yaml.

Example config.yaml block:

    lakebase:
      enabled: true                       # default false; opt-in
      project_id_prefix: "lb-intro"       # legacy fallback only; final id = "<prefix>-<email-slug>"
      pg_version: 17                      # default 17
      source_columns:                     # columns to COPY from the Delta source
        - order_id
        - customer_id
        - order_total_usd
        - status
        - order_date
      column_types:                       # Postgres DDL per column
        order_id: "BIGINT PRIMARY KEY"
        customer_id: "BIGINT"
        order_total_usd: "NUMERIC(10, 2)"
        status: "TEXT"
        order_date: "TIMESTAMP"
      warm_up: true                       # default true; runs SELECT 1 at end

Returns:
    {
        "enabled":        bool,
        "project_id":     str,
        "project_status": "created" | "reused",
        "host":           str,
        "user_email":     str,
        "credential":     DatabaseCredential,
        "lb_conn":        psycopg.Connection,
        "lb_table":       str,
        "seed_count":     int,
    }

When lakebase.enabled is false (or the section is missing) returns
{"enabled": False} and does nothing else.
"""

import re
from typing import Any, Dict

from pyspark.sql import SparkSession

from .config_loader import load_config


spark = SparkSession.builder.getOrCreate()


def _email_to_slug(email: str) -> str:
    """Convert an email local-part into a slug suitable for a Lakebase
    project_id: lowercase letters / digits / single hyphens, must end in
    alphanumeric. Falls back to 'demo' if the slug ends up empty."""
    local_part = email.split("@")[0].lower()
    slug = re.sub(r"[^a-z0-9]+", "-", local_part).strip("-")[:40].rstrip("-")
    return slug or "demo"


def setup_lakebase_environment(
    config_path: str,
    uc_result: Dict[str, Any],
    enable_xl: bool = None,
    project_id_suffix: str = None,
) -> Dict[str, Any]:
    cfg = load_config(config_path)
    lb_cfg = cfg.get_all().get("lakebase") or {}

    if not lb_cfg.get("enabled"):
        return {"enabled": False}

    # Lazy imports keep the cost off courses that do not enable Lakebase.
    import psycopg
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.postgres import Project, ProjectSpec

    w = WorkspaceClient()
    user_email = w.current_user.me().user_name

    # --- Project (idempotent get-or-create) -------------------------------
    # The project_id MUST be unique per setup so a single workspace can host
    # the lecture (demo) project and the lab project side by side. Callers
    # pass project_id_suffix="demo" or "lab" to differentiate the role.
    #
    # When the config sets a top-level `course_slug`, the id is built by the
    # centralized helper _lib.naming.project_name as
    #     lb-{course_slug}-{role}-{email-slug}   (<=63 bytes, byte-budgeted)
    # so every course shares one naming rule and cleanup can filter on the
    # "lb-" namespace. When course_slug is absent (pre-naming courses), the
    # legacy "<project_id_prefix>-<suffix>-<email>" form is preserved.
    #
    # Naming rule (Lakebase docs): 1-63 chars, lowercase letters + digits +
    # hyphens, no leading or trailing hyphen.
    course_slug = cfg.get_all().get("course_slug")
    _role = (project_id_suffix or "demo").strip().lower().replace("_", "-")
    if course_slug:
        from .naming import project_name
        project_id = project_name(course_slug, user_email, role=_role)
    else:
        prefix = lb_cfg.get("project_id_prefix", "lakebase")
        _slug = _email_to_slug(user_email)
        project_id = f"{prefix}-{_role}-{_slug}" if project_id_suffix else f"{prefix}-{_slug}"

    # display_name MUST equal project_id. The Lakebase UI project list shows
    # the display_name, while the notebook Configuration Values table tells the
    # learner to find "the project whose name matches the Lakebase project
    # value". If those diverge, the learner cannot locate their project. The
    # per-user, per-role project_id (lb-{course_slug}-{role}-{email-slug}) is
    # already unique, so using it verbatim as the display_name keeps demo and
    # lab visually distinct AND matches what the learner is told to look for.
    desired_display_name = project_id

    # Delete-then-create pattern: guarantees a fresh project with the right
    # display_name on every setup run. The seed data, lb_table, etc. are
    # rebuilt by the rest of the orchestrator below, so a destructive
    # recreate is safe for the classroom-setup use case (no user state is
    # held on the project between runs).
    #
    # We purge via the raw API rather than SDK delete_project(): the SDK path
    # (delete_project, even with purge=True on newer builds) SOFT-deletes and
    # reserves the slug for a ~7-day window, leaving a "tombstone" (get_project
    # still returns it, but its branch subtree is gone) that makes the next run
    # think the project is healthy and then fail on list_endpoints. The Serverless
    # V5 baseline SDK's delete_project does not even accept purge and always
    # soft-deletes. The raw ?purge=true DELETE removes the slug so the immediate
    # re-create succeeds. Purge is idempotent: a missing project 404s, which is fine.
    try:
        w.api_client.do(
            "DELETE", f"/api/2.0/postgres/projects/{project_id}",
            query={"purge": "true"},
        )
    except Exception:
        pass  # nothing to purge, or already gone

    # Create fresh with the desired display_name
    op = w.postgres.create_project(
        project=Project(spec=ProjectSpec(
            display_name=desired_display_name,
            pg_version=int(lb_cfg.get("pg_version", 17)),
        )),
        project_id=project_id,
    )
    op.wait()
    project_status = "recreated"

    # --- Endpoint + OAuth credential --------------------------------------
    endpoints = list(w.postgres.list_endpoints(
        parent=f"projects/{project_id}/branches/production"))
    endpoint_name = endpoints[0].name
    host = endpoints[0].status.hosts.host
    credential = w.postgres.generate_database_credential(endpoint=endpoint_name)

    # --- psycopg connection (keyword args avoid URL parsing of email '@') -
    lb_conn = psycopg.connect(
        host=host,
        dbname="databricks_postgres",
        user=user_email,
        password=credential.token,
        sslmode="require",
        autocommit=True,
    )

    # --- Table create + COPY-based seed (optional) ------------------------
    # column_types is the seed gate. When present, we CREATE TABLE in Postgres
    # mirroring the UC Delta source and COPY the rows over. When absent (most
    # concept-only courses, and lesson-teaches-mirroring courses like LB-302
    # / LB-501), we skip both — the lecture creates whatever tables it needs.
    col_types = lb_cfg.get("column_types") or {}
    lb_table = uc_result.get("table_name") if col_types else None
    seed_count = 0

    if col_types:
        source_cols = lb_cfg.get("source_columns") or list(col_types.keys())
        cols_ddl = ",\n            ".join(f"{c:<20} {t}" for c, t in col_types.items())
        with lb_conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {lb_table}")
            cur.execute(f"CREATE TABLE {lb_table} (\n            {cols_ddl}\n        )")

        src_fqn = f"{uc_result['catalog_name']}.{uc_result['schema_name']}.{lb_table}"
        seed_rows = spark.sql(f"SELECT {', '.join(source_cols)} FROM {src_fqn}").collect()

        with lb_conn.cursor() as cur:
            with cur.copy(f"COPY {lb_table} ({', '.join(source_cols)}) FROM STDIN") as copy:
                for r in seed_rows:
                    copy.write_row(tuple(getattr(r, c) for c in source_cols))
        seed_count = len(seed_rows)

    # --- Warm-up so the first demo query does not pay scale-from-zero -----
    if lb_cfg.get("warm_up", True):
        with lb_conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()

    # --- Async XL table load (~1.5M rows from samples.tpch.orders) --------
    # Runs in a background thread so it doesn't block the lecture. C.3's
    # aggregation demo calls wait_for_xl() to ensure the table is ready
    # before timing the comparison. The XL table omits REPLICA IDENTITY
    # FULL on purpose so it appears as "Skipped" in the CDF dialog (B.3).
    xl_status = {"state": "pending", "rows": 0, "elapsed_ms": 0, "error": None}
    xl_cfg_enabled = lb_cfg.get("xl_table_enabled", True)
    xl_enabled = enable_xl if enable_xl is not None else xl_cfg_enabled
    lb_table_xl = f"{lb_table}_xl" if (lb_table and xl_enabled) else None

    if lb_table_xl:
        import threading

        # Capture variables for the background thread
        _endpoint = endpoint_name
        _host = host
        _user = user_email
        _w = w
        _col_types = col_types
        _src_cols = lb_cfg.get("source_columns") or list(col_types.keys())
        _spark = spark  # captured from outer notebook scope

        def _load_xl():
            import time as _time, psycopg as _psy
            try:
                xl_status["state"] = "loading"
                _t0 = _time.perf_counter()

                # Fresh credential and dedicated connection (don't share with main thread)
                _cred = _w.postgres.generate_database_credential(endpoint=_endpoint)
                _bg = _psy.connect(
                    host=_host, dbname="databricks_postgres",
                    user=_user, password=_cred.token,
                    sslmode="require", autocommit=True,
                )
                try:
                    _ddl = ",\n            ".join(f"{c:<20} {t}" for c, t in _col_types.items())
                    with _bg.cursor() as _cur:
                        _cur.execute(f"DROP TABLE IF EXISTS {lb_table_xl}")
                        _cur.execute(f"CREATE TABLE {lb_table_xl} (\n            {_ddl}\n        )")

                    # Pull the full samples.tpch.orders (~1.5M rows), mapping columns to our schema
                    _rows = _spark.sql(
                        "SELECT o_orderkey AS order_id, "
                        "       o_custkey AS customer_id, "
                        "       o_totalprice AS order_total_usd, "
                        "       o_orderstatus AS status, "
                        "       o_orderdate AS order_date "
                        "FROM samples.tpch.orders"
                    ).collect()

                    with _bg.cursor() as _cur:
                        with _cur.copy(f"COPY {lb_table_xl} ({', '.join(_src_cols)}) FROM STDIN") as _copy:
                            for _r in _rows:
                                _copy.write_row(tuple(getattr(_r, _c) for _c in _src_cols))

                    # Index customer_id so point-lookup-style queries against the XL table stay fast
                    with _bg.cursor() as _cur:
                        _cur.execute(f"CREATE INDEX IF NOT EXISTS {lb_table_xl}_cust_idx ON {lb_table_xl}(customer_id)")

                    xl_status["rows"] = len(_rows)
                    xl_status["state"] = "ready"
                finally:
                    _bg.close()
                xl_status["elapsed_ms"] = (_time.perf_counter() - _t0) * 1000.0
            except Exception as _e:
                xl_status["state"] = "error"
                xl_status["error"] = repr(_e)

        threading.Thread(target=_load_xl, daemon=True).start()

    return {
        "enabled":        True,
        "project_id":     project_id,
        "project_status": project_status,
        "host":           host,
        "user_email":     user_email,
        "credential":     credential,
        "lb_conn":        lb_conn,
        "lb_table":       lb_table,    # None when no seed
        "seed_count":     seed_count,  # 0 when no seed
        "lb_table_xl":    lb_table_xl, # None when XL disabled
        "xl_status":      xl_status,
    }
