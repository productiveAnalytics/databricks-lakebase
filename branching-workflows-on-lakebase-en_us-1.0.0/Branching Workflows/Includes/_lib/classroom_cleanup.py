"""Classroom teardown for the course.

Implements cleanup_classroom(config_path=...), the shared helper the end-of-
notebook "Clean up classroom resources" cell calls. It reconstructs the names
setup created (Lakebase project, deployed app, UC schema) from config + the
current user, then removes each. Idempotent: anything already gone is skipped.

This was previously imported but never implemented, so the cleanup cell errored
when uncommented. Naming here MUST match how setup builds the same names:
  - project id  -> naming.project_name(course_slug, email, role="demo")
  - app name    -> naming.course_app_name(course_tag, email)   (app-integrated courses)
  - catalog     -> catalog_utils.build_user_catalog(prefix=catalog.prefix)
  - schema      -> catalog.schema_name (course-specific; created by setup)
"""
from databricks.sdk import WorkspaceClient

from .config_loader import ConfigLoader
from .naming import project_name, course_app_name
from .catalog_utils import build_user_catalog


def cleanup_classroom(config_path, course_tag=None, spark=None, app_names=None, workspace_client=None):
    """Remove every resource this course provisioned for the current user.

    config_path: path to the course's Includes/config/config.yaml.
    course_tag:  the short app marker used by course_app_name (e.g. "601"). If
                 None, the app step is skipped (courses with no app).
    spark:       the notebook's spark session (for dropping the course schema).
                 If None, the schema-removal step is skipped.
    app_names:   optional list of EXACT app names to delete (for courses whose
                 apps do not follow the course_app_name convention, e.g. LB-201's
                 orderops-prod-v1 / orderops-dev-v2). Deleted in addition to the
                 course_tag app.
    """
    w = workspace_client or WorkspaceClient()
    cfg = ConfigLoader(config_path)
    user_email = w.current_user.me().user_name

    print("Cleaning up classroom resources...")

    # 1. Deployed app(s) (removing an app removes its workspace-managed SP too).
    _to_delete = []
    if course_tag:
        _to_delete.append(course_app_name(course_tag, user_email))
    if app_names:
        _to_delete.extend(app_names)
    for app_name in _to_delete:
        try:
            w.apps.delete(name=app_name)
            print(f"  App deleted: {app_name}")
        except Exception as e:
            print(f"  App already gone or not deletable ({app_name}): {type(e).__name__}")

    # 2. Lakebase project (all branches, endpoints, replicas) for demo + lab roles.
    course_slug = cfg.get_all().get("course_slug")
    if course_slug:
        for role in ("demo", "lab"):
            pid = project_name(course_slug, user_email, role=role)
            try:
                op = w.postgres.delete_project(name=f"projects/{pid}", purge=True)
                if hasattr(op, "wait"):
                    op.wait()
                print(f"  Lakebase project purged: {pid}")
            except Exception as e:
                print(f"  Project already gone ({role}): {type(e).__name__}")

    # 3. The course's UC SCHEMA (tables, views, volumes, functions, models) that
    #    setup created. Drop ONLY the schema -- do NOT drop the catalog.
    #    build_user_catalog returns a per-learner catalog that on Vocareum is
    #    platform-provisioned (named after the learner and shared across every
    #    course that learner takes), so dropping the catalog would destroy
    #    resources this course never created, including other courses' work. The
    #    schema is course-created and course-uniquely named, so DROP SCHEMA ...
    #    CASCADE removes this course's own objects and nothing else.
    if spark is not None:
        cat_cfg = cfg.get_catalog_config()
        prefix = cat_cfg.get("prefix", "labuser")
        schema_name = cat_cfg.get("schema_name")
        try:
            catalog_name = build_user_catalog(prefix=prefix)
        except Exception as e:
            catalog_name = None
            print(f"  Catalog resolve skipped: {type(e).__name__}")
        if catalog_name and schema_name:
            fqn = f"{catalog_name}.{schema_name}"
            try:
                spark.sql(f"DROP SCHEMA IF EXISTS {fqn} CASCADE")
                print(f"  Schema dropped: {fqn}")
            except Exception as e:
                print(f"  Schema drop skipped ({fqn}): {type(e).__name__}")

    print("Cleanup complete.")
