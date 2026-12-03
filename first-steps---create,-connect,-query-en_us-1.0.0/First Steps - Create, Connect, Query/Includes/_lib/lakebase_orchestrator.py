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
      project_id_prefix: "intro-lakebase"    # final id = "<prefix>-<email-slug>"
      display_name: "Intro Lakebase Demo"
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
    # the lecture project and the lab project side by side (and any future
    # lecture/lab variants). Callers pass project_id_suffix="lecture" or
    # "lab" to differentiate; if omitted, the legacy "<prefix>-<email>" form
    # is preserved.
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

    # Derive a distinct display_name per setup so the UI list visually
    # separates the lecture project from the lab project (the project list
    # in the Lakebase UI shows the display_name, not the project_id).
    _base_display_name = lb_cfg.get("display_name", project_id)
    if project_id_suffix:
        _suffix_pretty = project_id_suffix.strip().lower().capitalize()
        desired_display_name = f"{_base_display_name} ({_suffix_pretty})"
    else:
        desired_display_name = _base_display_name

    try:
        w.postgres.get_project(name=f"projects/{project_id}")
        project_status = "reused"
    except Exception:
        op = w.postgres.create_project(
            project=Project(spec=ProjectSpec(
                display_name=desired_display_name,
                pg_version=int(lb_cfg.get("pg_version", 17)),
            )),
            project_id=project_id,
        )
        op.wait()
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
