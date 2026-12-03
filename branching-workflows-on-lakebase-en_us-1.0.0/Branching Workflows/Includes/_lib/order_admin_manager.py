"""Deploy the LB-201 OrderOps admin apps (prod-v1 and dev-v2).

One app codebase, deployed twice, each bound to one branch:
  - orderops-prod-v1 -> production branch (v1 schema)
  - orderops-dev-v2  -> development branch (v2 schema: priority + fulfillment_note)

Editing in one app changes only its branch: copy-on-write isolation shown by
using two real admin consoles side by side. The dev-v2 schema reaches production
by RE-RUNNING the v2 migration against production (there is no branch merge, per
the Lakebase dev-workflow docs); the notebook does that, then the prod-v1 app
shows the new fields.

Same rules learned building LB-601:
  - Source of truth under Includes/order-admin-src/; deploy folder materialized
    via the workspace API each run (FUSE writes are not first-class objects).
  - Endpoint hosts resolved in the NOTEBOOK; app.yaml generated placeholder-free;
    workspace uploads pass format=ImportFormat.RAW.
  - The app is read+write, so the SP gets SELECT + UPDATE on the table per branch.
"""
import os
import psycopg
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.apps import App, AppDeployment
from databricks.sdk.service.workspace import ImportFormat


def materialize_app_source(src_dir, deploy_dir, workspace_client=None):
    """Copy committed app source into a fresh deploy folder via the workspace API."""
    w = workspace_client or WorkspaceClient()
    w.workspace.mkdirs(deploy_dir)
    for fname in ("app.py", "requirements.txt"):
        with open(os.path.join(src_dir, fname)) as f:
            contents = f.read()
        w.workspace.upload(path=f"{deploy_dir}/{fname}",
                           content=contents.encode("utf-8"),
                           format=ImportFormat.RAW, overwrite=True)
    return deploy_dir


def _endpoint_and_host(w, project_id, branch):
    eps = list(w.postgres.list_endpoints(parent=f"projects/{project_id}/branches/{branch}"))
    if not eps:
        raise RuntimeError(f"no endpoint on branch {branch}")
    ep = eps[0]
    return ep.name, ep.status.hosts.host


def _grant_sp_rw(host, admin_user, admin_token, sp_client_id, table):
    """Grant the SP CONNECT/USAGE + SELECT + UPDATE on the table on ONE branch.

    The admin console edits orders, so it needs UPDATE (and USAGE/SELECT on the
    sequence is not needed since we only UPDATE existing rows, not INSERT).
    """
    admin_conn = (f"dbname=databricks_postgres user={admin_user} host={host} "
                  "port=5432 sslmode=require")
    with psycopg.connect(admin_conn, password=admin_token) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS databricks_auth;")
            # Idempotent role creation: a redeploy of the same app reuses the same
            # service principal, so its role already exists and databricks_create_role
            # would raise DuplicateObject. Only create it when it is missing; the
            # grants below are idempotent and always run.
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (sp_client_id,))
            if cur.fetchone() is None:
                cur.execute("SELECT databricks_create_role(%s, 'SERVICE_PRINCIPAL');", (sp_client_id,))
            cur.execute(f'GRANT CONNECT ON DATABASE databricks_postgres TO "{sp_client_id}";')
            cur.execute(f'GRANT USAGE ON SCHEMA public TO "{sp_client_id}";')
            cur.execute(f'GRANT SELECT, UPDATE ON TABLE public.{table} TO "{sp_client_id}";')
            # Add a BASE "last modified" column so the admin console can sort the
            # most recently changed orders to the top. Added on EVERY branch this
            # app deploys against (production and development), so it exists on both
            # before any schema diff and never appears as a v1-vs-v2 difference.
            cur.execute(
                f"ALTER TABLE public.{table} "
                "ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ")
        conn.commit()


def _upload_app_yaml(w, app_source_dir, sp_client_id, variant, title, branch,
                     endpoint_name, host, table):
    yaml_text = (
        "command: ['uvicorn', 'app:app', '--host', '0.0.0.0', '--port', '8000']\n"
        "env:\n"
        "  - name: PGDATABASE\n    value: 'databricks_postgres'\n"
        f"  - name: PGUSER\n    value: '{sp_client_id}'\n"
        "  - name: PGPORT\n    value: '5432'\n"
        "  - name: PGSSLMODE\n    value: 'require'\n"
        f"  - name: PGHOST\n    value: '{host}'\n"
        f"  - name: APP_VARIANT\n    value: '{variant}'\n"
        f"  - name: APP_TITLE\n    value: '{title}'\n"
        f"  - name: BRANCH\n    value: '{branch}'\n"
        f"  - name: ENDPOINT_NAME\n    value: '{endpoint_name}'\n"
        f"  - name: TABLE_NAME\n    value: '{table}'\n"
    )
    assert "{" not in yaml_text, f"placeholder left in app.yaml:\n{yaml_text}"
    w.workspace.upload(path=f"{app_source_dir}/app.yaml",
                       content=yaml_text.encode("utf-8"),
                       format=ImportFormat.RAW, overwrite=True)


def deploy_admin_app(app_source_dir, app_name, variant, title, branch,
                     admin_user, admin_token, project_id, table="orders",
                     workspace_client=None):
    """Deploy ONE admin app bound to one branch. Returns (url, sp_client_id)."""
    w = workspace_client or WorkspaceClient()
    try:
        app = w.apps.get(name=app_name)
    except Exception:
        app = w.apps.create(app=App(name=app_name)).result()
    sp_client_id = app.service_principal_client_id

    endpoint_name, host = _endpoint_and_host(w, project_id, branch)
    _grant_sp_rw(host, admin_user, admin_token, sp_client_id, table)
    _upload_app_yaml(w, app_source_dir, sp_client_id, variant, title, branch,
                     endpoint_name, host, table)
    deployment = w.apps.deploy(
        app_name=app_name,
        app_deployment=AppDeployment(source_code_path=app_source_dir),
    ).result()
    app = w.apps.get(name=app_name)
    print(f"[order-admin:{variant}] deployment: {deployment.status.state}")
    print(f"[order-admin:{variant}] url:        {app.url}")
    return app.url, sp_client_id
