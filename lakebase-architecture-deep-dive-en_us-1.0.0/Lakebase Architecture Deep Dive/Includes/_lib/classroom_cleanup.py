"""Tear down every per-learner resource a course provisioned, in one call.

Cleanup is the mirror image of setup. Setup namespaces everything it creates
under `lb-*` (Lakebase projects, apps) or, for UC, a per-learner catalog plus a
course-specific schema inside it. It derives every name from `course_slug` +
the learner's email. This module regenerates those names and deletes each
resource with the same primitives setup uses internally. Everything is
best-effort and idempotent: a resource that is already gone is treated as
success, so the call is safe to run more than once and safe when a course only
used some of these resource types.

What it removes (a superset across all courses; anything absent for a given
course simply 404s and is skipped):
  - The course's UC SCHEMA (DROP SCHEMA ... CASCADE) -> every table, view,
    volume, UC function, and registered model the lecture/demo/lab created
    inside it. The CATALOG is deliberately LEFT IN PLACE: build_user_catalog
    returns a per-learner catalog that on Vocareum is platform-provisioned
    (named after the learner and shared across every course that learner takes),
    so dropping the catalog would destroy other courses' data. The schema, by
    contrast, is course-created and course-uniquely named, so dropping it only
    removes this course's own objects.
  - Lakebase Autoscaling projects (demo + lab, plus the migration course's
    lab-src / lab-tgt) via hard PURGE -> all branches, synced tables, SP roles
  - Databricks Apps (lecture + lab + lab-dev) via w.apps.delete -> the app AND
    its workspace-managed service principal
  - UC federation securables a governance course creates outside the per-learner
    catalog (CONNECTION + FOREIGN CATALOG, lecture + lab variants)
  - Feature Engineering online store a features course creates
    (lb-{course_slug}-store-{email})
  - Managed synced tables (Lakebase-side pipeline objects a features/reverse-ETL
    course creates) that a DROP SCHEMA does not remove -- deleted first

Usage (one line from a notebook, after Classroom-Setup ran):

    from _lib import cleanup_classroom
    cleanup_classroom(config_path=_config_path)
"""

from typing import Any, Dict, List

from pyspark.sql import SparkSession

from .config_loader import load_config
from .naming import project_name, app_name, email_to_slug, online_store_name

spark = SparkSession.builder.getOrCreate()


def _drop_schema(catalog_name: str, schema_name: str, results: List[str]) -> None:
    # Drop the course's schema and everything in it (tables, views, volumes, UC
    # functions, registered models) while LEAVING THE CATALOG IN PLACE. The
    # catalog is per-learner/platform-provisioned on Vocareum and shared across
    # every course that learner takes, so dropping it would destroy resources
    # this course never created. The schema is course-created and
    # course-uniquely named, so a CASCADE drop here only removes this course's
    # own objects. Best-effort and idempotent: a fully qualified 2-part name is
    # used and IF EXISTS makes an already-gone schema a no-op.
    fqn = f"{catalog_name}.{schema_name}"
    try:
        spark.sql(f"DROP SCHEMA IF EXISTS {fqn} CASCADE")
        results.append(f"schema dropped: {fqn}")
    except Exception as e:
        results.append(f"schema skip ({fqn}): {type(e).__name__}")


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
    # Lakebase-side pipeline object that a DROP SCHEMA does NOT remove, so it
    # must be deleted explicitly (and BEFORE the schema drop, matching setup's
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

    # 0. Managed synced tables (Lakebase-side pipeline objects). A DROP SCHEMA
    #    does NOT remove these, so delete them FIRST -- before the schema drop
    #    and before the online-store/project deletes -- matching setup's own
    #    teardown order. Only feature/reverse-ETL courses have them; the derived
    #    names simply 404 and skip elsewhere. (LB-501 online features.)
    if catalog_name and schema_name:
        for _st in ("customer_features_online", "customer_features_fe_online",
                    "user_features_synced"):
            _delete_synced_table(w, f"{catalog_name}.{schema_name}.{_st}", results)

    # 1. The course's UC SCHEMA (tables, views, volumes, functions, models). Drop
    #    ONLY the schema this course created -- NOT the catalog. build_user_catalog
    #    returns a per-learner catalog that on Vocareum is platform-provisioned
    #    (named after the learner, shared across every course that learner takes),
    #    so dropping the catalog would destroy other courses' data. The schema is
    #    course-created and course-uniquely named, so DROP SCHEMA ... CASCADE
    #    removes this course's objects and nothing else.
    if catalog_name and schema_name:
        _drop_schema(catalog_name, schema_name, results)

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
