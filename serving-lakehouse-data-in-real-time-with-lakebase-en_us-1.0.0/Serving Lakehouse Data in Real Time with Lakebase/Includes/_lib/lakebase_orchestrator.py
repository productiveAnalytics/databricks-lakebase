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
      project_id_prefix: "lb-online-features"  # legacy fallback only; ignored
                                          # when course_slug is set (id then =
                                          # lb-<course_slug>-<role>-<email_slug>)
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
    project_id_suffix: str = "",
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

    # --- Project ----------------------------------------------------------
    # project_id_suffix lets one course provision distinct projects per lesson
    # (e.g. "lecture" vs "lab") so they don't collide. Empty by default, so
    # courses that pass nothing keep the plain "<prefix>-<slug>" id.
    #
    # When the course declares a `course_slug` (Phase 2 naming standard), build
    # the project id from the shared naming.project_name helper so the id is
    # number-free and per-user-unique: lb-<slug>-<role>-<email_slug>. The role
    # comes from project_id_suffix; "lecture" is normalized to "demo" so the
    # learner never sees a lesson-type token in a provisioned resource name.
    course_slug = cfg.get_all().get("course_slug")
    _role = project_id_suffix.strip().lower() if project_id_suffix else None
    if _role == "lecture":
        _role = "demo"
    if course_slug:
        from .naming import project_name as _project_name
        project_id = _project_name(course_slug, user_email, role=_role or "demo")
    else:
        prefix = lb_cfg.get("project_id_prefix", "lakebase")
        _suffix = f"-{project_id_suffix}" if project_id_suffix else ""
        project_id = f"{prefix}{_suffix}-{_email_to_slug(user_email)}"

    def _create_project():
        op = w.postgres.create_project(
            project=Project(spec=ProjectSpec(
                # display_name is intentionally identical to project_id so the
                # name shown in the Lakebase UI matches the id every notebook
                # references. Do not read a separate display_name from config.
                display_name=project_id,
                pg_version=int(lb_cfg.get("pg_version", 17)),
            )),
            project_id=project_id,
        )
        op.wait()

    if lb_cfg.get("reset_on_setup"):
        # Fresh-every-run mode (opt-in per course via `lakebase.reset_on_setup:
        # true`). Hard-PURGE any existing project, then create a clean one. We
        # purge via the raw API rather than SDK delete_project(): the SDK path
        # SOFT-deletes and reserves the slug for a ~7-day window, which leaves a
        # "tombstone" (get_project still returns it, but its branch subtree is
        # gone) that makes a later get-or-create wrongly think the project is
        # healthy and then fail on list_endpoints. Purge removes the slug so the
        # immediate re-create succeeds. Purge is idempotent: a missing project
        # 404s, which is fine.
        try:
            w.api_client.do(
                "DELETE", f"/api/2.0/postgres/projects/{project_id}",
                query={"purge": "true"},
            )
        except Exception:
            pass  # nothing to purge, or already gone
        _create_project()
        project_status = "recreated"
    else:
        # Idempotent get-or-create (default): reuse an existing project.
        try:
            w.postgres.get_project(name=f"projects/{project_id}")
            project_status = "reused"
        except Exception:
            _create_project()
            project_status = "created"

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
    }
