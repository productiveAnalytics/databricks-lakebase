"""Tear down every per-learner resource a course provisioned, in one call.

Cleanup is the mirror image of setup. Setup namespaces everything it creates
under `lb-*` (Lakebase projects, apps) or a `labuser_{email}` UC catalog, and
derives every name from `course_slug` + the learner's email. This module
regenerates those names and deletes each resource with the same primitives
setup uses internally. Everything is best-effort and idempotent: a resource
that is already gone is treated as success, so the call is safe to run more
than once and safe when a course only used some of these resource types.

What it removes (a superset across all courses; anything absent for a given
course simply 404s and is skipped):
  - Course data inside the per-learner schema: tables/views and volumes the
    lecture/demo created (orders, feedback_events, customers_source, seed volume).
    Only the DATA is removed -- the catalog and the schema are left in place,
    because the catalog is per-learner/platform-provisioned (shared across
    courses on Vocareum) and dropping it would destroy resources this course
    never created.
  - Lakebase Autoscaling projects (demo + lab, plus the migration course's
    lab-src / lab-tgt) via hard PURGE -> all branches, synced tables, SP roles
  - Databricks Apps (lecture + lab + lab-dev) via w.apps.delete -> the app AND
    its workspace-managed service principal
  - UC federation securables a governance course creates outside the per-learner
    catalog (CONNECTION + FOREIGN CATALOG, lecture + lab variants)
  - Feature Engineering online store a features course creates
    (lb-{course_slug}-store-{email})
  - Managed synced tables (Lakebase-side pipeline objects a features/reverse-ETL
    course creates) that a DROP CATALOG does not remove -- deleted first

Usage (one line from a notebook, after Classroom-Setup ran):

    from _lib import cleanup_classroom
    cleanup_classroom(config_path=_config_path)
"""

from typing import Any, Dict, List

from pyspark.sql import SparkSession

from .config_loader import load_config
from .naming import project_name, app_name, email_to_slug, online_store_name

spark = SparkSession.builder.getOrCreate()


def _empty_schema(catalog_name: str, schema_name: str, results: List[str]) -> None:
    # Drop the DATA the course created inside a schema (tables/views + volumes)
    # while leaving the schema AND the catalog in place. Used when the catalog is
    # platform-owned (e.g. Vocareum's per-learner catalog) rather than
    # course-created: dropping the catalog -- or even the schema -- there would
    # destroy resources the course did not provision, including other courses'
    # work in the same catalog. Best-effort and idempotent: a fully qualified
    # 3-part name is used for every drop, and any error per object is swallowed
    # as a skip so one missing object never aborts the rest.
    ns = f"{catalog_name}.{schema_name}"
    try:
        tables = [
            r["tableName"] for r in spark.sql(f"SHOW TABLES IN {ns}").collect()
        ]
    except Exception as e:
        results.append(f"schema data skip ({ns}): {type(e).__name__}")
        return
    for t in tables:
        fqn = f"{ns}.{t}"
        try:
            spark.sql(f"DROP TABLE IF EXISTS {fqn}")
            results.append(f"table dropped: {fqn}")
        except Exception:
            # Might be a view rather than a table.
            try:
                spark.sql(f"DROP VIEW IF EXISTS {fqn}")
                results.append(f"view dropped: {fqn}")
            except Exception as e:
                results.append(f"table skip ({fqn}): {type(e).__name__}")
    try:
        volumes = [
            r["volume_name"] for r in spark.sql(f"SHOW VOLUMES IN {ns}").collect()
        ]
    except Exception:
        volumes = []
    for v in volumes:
        fqn = f"{ns}.{v}"
        try:
            spark.sql(f"DROP VOLUME IF EXISTS {fqn}")
            results.append(f"volume dropped: {fqn}")
        except Exception as e:
            results.append(f"volume skip ({fqn}): {type(e).__name__}")


def _purge_project(w, project_id: str, results: List[str]) -> None:
    # Hard purge (not SDK delete_project, which soft-deletes and reserves the
    # slug). 404 = already gone = fine. Mirrors the reset in setup.
    try:
        w.api_client.do(
            "DELETE", f"/api/2.0/postgres/projects/{project_id}",
            query={"purge": "true"},
        )
        results.append(f"lakebase project purged: {project_id}")
    except Exception as e:
        results.append(f"lakebase project skip ({project_id}): {type(e).__name__}")


def _delete_app(w, name: str, results: List[str]) -> None:
    try:
        w.apps.get(name=name)
    except Exception:
        return  # no such app; skip silently
    try:
        w.apps.delete(name=name)
        results.append(f"app deleted (with its SP): {name}")
    except Exception as e:
        results.append(f"app skip ({name}): {type(e).__name__}")


def _drop_uc_securable(kind: str, name: str, results: List[str]) -> None:
    # Drop a metastore-level securable (CONNECTION / FOREIGN CATALOG) that a
    # governance/federation course created outside the per-learner catalog.
    # Idempotent: IF EXISTS where supported, and any error is swallowed as a skip.
    #
    # NOTE: there is no `DROP FOREIGN CATALOG` statement in Databricks SQL -- a
    # foreign catalog is dropped with plain `DROP CATALOG ... CASCADE`, exactly
    # like a managed catalog. `kind` is the human label used in the result log;
    # `stmt` is the actual SQL keyword. A foreign catalog must also be dropped
    # BEFORE its connection (a connection in use by a catalog cannot be deleted),
    # which the call order below already guarantees.
    stmt = "CATALOG" if kind == "FOREIGN CATALOG" else kind
    cascade = " CASCADE" if stmt == "CATALOG" else ""
    try:
        spark.sql(f"DROP {stmt} IF EXISTS {name}{cascade}")
        results.append(f"{kind.lower()} dropped: {name}")
    except Exception:
        # Some runtimes reject IF EXISTS on CONNECTION; try without it.
        try:
            spark.sql(f"DROP {stmt} {name}{cascade}")
            results.append(f"{kind.lower()} dropped: {name}")
        except Exception as e:
            results.append(f"{kind.lower()} skip ({name}): {type(e).__name__}")


def _delete_synced_table(w, fqn: str, results: List[str]) -> None:
    # Delete a Lakebase managed synced table by its UC 3-part name. This is a
    # Lakebase-side pipeline object that a DROP CATALOG does NOT remove, so it
    # must be deleted explicitly (and BEFORE the catalog drop, matching setup's
    # own teardown order). Absent = fine.
    try:
        w.postgres.get_synced_table(name=f"synced_tables/{fqn}")
    except Exception:
        return  # not a synced table / absent; skip silently
    try:
        w.postgres.delete_synced_table(name=f"synced_tables/{fqn}")
        results.append(f"synced table deleted: {fqn}")
    except Exception as e:
        results.append(f"synced table skip ({fqn}): {type(e).__name__}")


def _delete_online_store(store_name: str, results: List[str]) -> None:
    # Delete a Feature Engineering online store a features course created. Lazy
    # import so non-feature courses never pay for the databricks-feature-engineering
    # dependency. 404 / absent = fine.
    try:
        from databricks.feature_engineering import FeatureEngineeringClient
    except Exception:
        return  # FE SDK not installed here; nothing to do
    try:
        fe = FeatureEngineeringClient()
        fe.delete_online_store(name=store_name)
        results.append(f"online store deleted: {store_name}")
    except Exception as e:
        results.append(f"online store skip ({store_name}): {type(e).__name__}")


def cleanup_classroom(config_path: str, verbose: bool = True) -> Dict[str, Any]:
    """Delete every per-learner resource this course provisioned. Idempotent."""
    from databricks.sdk import WorkspaceClient
    from .catalog_utils import build_user_catalog

    cfg = load_config(config_path)
    course_slug = cfg.get_all().get("course_slug")
    _cat_cfg = cfg.get_catalog_config()
    catalog_prefix = (_cat_cfg.get("prefix") or "labuser")
    schema_name = _cat_cfg.get("schema_name")

    w = WorkspaceClient()
    email = w.current_user.me().user_name
    slug = email_to_slug(email)
    results: List[str] = []

    # Resolve the per-user catalog once (used by steps 0 and 1).
    try:
        catalog_name = build_user_catalog(prefix=catalog_prefix)
    except Exception as e:
        catalog_name = None
        results.append(f"catalog resolve skip: {type(e).__name__}")

    # 0. Managed synced tables (Lakebase-side pipeline objects). A DROP CATALOG
    #    does NOT remove these, so delete them FIRST -- before the catalog drop
    #    and before the online-store/project deletes -- matching setup's own
    #    teardown order. Only feature/reverse-ETL courses have them; the derived
    #    names simply 404 and skip elsewhere. (LB-501 online features.)
    if catalog_name and schema_name:
        for _st in ("customer_features_online", "customer_features_fe_online",
                    "user_features_synced"):
            _delete_synced_table(w, f"{catalog_name}.{schema_name}.{_st}", results)

    # 1. Course data (tables/views + volumes: orders, feedback_events,
    #    customers_source, the seed volume). Remove ONLY the data this course
    #    created inside its schema -- do NOT drop the catalog or the schema.
    #    build_user_catalog returns a per-learner catalog that on Vocareum is
    #    platform-provisioned (named after the learner, shared across courses), so
    #    dropping the catalog or schema would destroy resources this course never
    #    made, including other courses' work. Emptying the schema is the correct,
    #    non-destructive teardown; the schema and catalog are left in place.
    if catalog_name and schema_name:
        _empty_schema(catalog_name, schema_name, results)

    # 2. Lakebase projects: demo (lecture) + lab, plus the migration course's
    #    lab-src / lab-tgt source+target projects. Purging a project also removes
    #    its branches, managed synced tables, and per-project SP roles. Roles that
    #    don't exist for a given course simply 404 and skip.
    if course_slug:
        for role in ("demo", "lab", "lab-src", "lab-tgt"):
            try:
                _purge_project(w, project_name(course_slug, email, role=role), results)
            except Exception as e:
                results.append(f"project name skip ({role}): {type(e).__name__}")

    # 3. Databricks Apps + their SPs: lecture app, lab app, lab-dev app.
    #    Non-app courses simply 404 and skip.
    for name in (app_name(email), f"lb-lab-{slug}", f"lb-lab-{slug}-dev"):
        _delete_app(w, name, results)

    # 4. UC federation securables a governance course creates OUTSIDE the
    #    per-learner catalog (LB-301). These are named from the per-USER email
    #    slug (NOT course_slug): the lecture makes `{slug}_user_uc` +
    #    `{slug}_lakebase_conn`; the lab makes `{slug}_lakebase_lab_uc` +
    #    `{slug}_lakebase_lab_conn`. Names are backtick-quoted (they contain
    #    hyphens). Non-governance courses have none -> skip.
    for cat_name in (f"{slug}_user_uc", f"{slug}_lakebase_lab_uc"):
        _drop_uc_securable("FOREIGN CATALOG", f"`{cat_name}`", results)
    for conn_name in (f"{slug}_lakebase_conn", f"{slug}_lakebase_lab_conn"):
        _drop_uc_securable("CONNECTION", f"`{conn_name}`", results)

    # 5. Feature Engineering online store a features course creates (LB-501).
    #    Named lb-{course_slug}-store-{email}. Absent for other courses -> skip.
    if course_slug:
        try:
            _delete_online_store(online_store_name(course_slug, email), results)
        except Exception as e:
            results.append(f"online store name skip: {type(e).__name__}")

    if verbose:
        print("Classroom cleanup complete. Removed:")
        for r in results:
            print(f"  - {r}")
        print("\nAll resources are per-learner; re-run Classroom-Setup to recreate them.")

    return {"user": email, "course_slug": course_slug, "actions": results}
