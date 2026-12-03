import os
from fastapi import FastAPI, Form
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from databricks.sdk import WorkspaceClient
import psycopg
from psycopg_pool import ConnectionPool

app = FastAPI()
w = WorkspaceClient()  # app SP identity from the Apps runtime

# ---------------------------------------------------------------------------
# OrderOps admin console. One codebase, deployed twice:
#   - orderops-prod-v1  -> production branch, v1 schema
#   - orderops-dev-v2   -> development branch, v2 schema (adds priority +
#                          fulfillment_note): the feature under development.
# Each deploy is bound to ONE branch, so editing here changes only that branch:
# that is copy-on-write isolation, proven by using two real apps side by side.
#
# app.yaml injects: APP_VARIANT (v1|v2), APP_TITLE, BRANCH, ENDPOINT_NAME, PGHOST.
# The endpoint host is resolved in the notebook (SP can't read that API).
# ---------------------------------------------------------------------------
VARIANT = os.environ.get("APP_VARIANT", "v1")          # "v1" or "v2"
APP_TITLE = os.environ.get("APP_TITLE", "OrderOps Admin")
BRANCH = os.environ.get("BRANCH", "production")
ENDPOINT_NAME = os.environ["ENDPOINT_NAME"]
TABLE = os.environ.get("TABLE_NAME", "orders")
IS_V2 = VARIANT == "v2"

# v2 adds two columns to the edit form + table. These exist only where the v2
# migration has run (the dev branch, until the schema is graduated to prod).
V2_COLS = ["priority", "fulfillment_note"]


class OAuthConnection(psycopg.Connection):
    """Fresh OAuth token per physical connect (the LB-401 pattern)."""
    @classmethod
    def connect(cls, conninfo="", **kwargs):
        cred = w.postgres.generate_database_credential(endpoint=ENDPOINT_NAME)
        kwargs["password"] = cred.token
        return super().connect(conninfo, **kwargs)


pool = ConnectionPool(
    conninfo=(
        f"dbname={os.environ['PGDATABASE']} user={os.environ['PGUSER']} "
        f"host={os.environ['PGHOST']} port={os.environ['PGPORT']} "
        f"sslmode={os.environ['PGSSLMODE']} connect_timeout=10"
    ),
    connection_class=OAuthConnection, min_size=1, max_size=5, open=True,
)


def _has_col(cur, col):
    cur.execute(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
        "WHERE table_name = %s AND column_name = %s)", (TABLE, col))
    return cur.fetchone()[0]


def _live_v2_cols(cur):
    """Which v2 columns actually exist on THIS branch right now."""
    return [c for c in V2_COLS if _has_col(cur, c)]


ACCENT = "#7A4FBF" if IS_V2 else "#1B5162"   # dev = violet, prod = teal


def _page(inner):
    tag = ("DEV &middot; v2 &middot; " + BRANCH) if IS_V2 else ("PROD &middot; v1 &middot; " + BRANCH)
    return f"""<!doctype html><html><head><meta charset="utf-8"><title>{APP_TITLE}</title>
<style>
  :root {{ --ink:#1B3139; --line:#DCE0E2; --bg:#F9F7F4; --card:#fff; --accent:{ACCENT}; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; background:var(--bg); color:var(--ink);
          font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif; }}
  .bar {{ background:var(--accent); color:#fff; padding:14px 22px; display:flex; align-items:center; gap:12px; }}
  .bar h1 {{ font-size:16pt; margin:0; font-weight:800; }}
  .bar .env {{ margin-left:auto; font-family:ui-monospace,monospace; font-size:11pt;
               background:rgba(255,255,255,.2); padding:5px 12px; border-radius:999px; font-weight:700; }}
  .wrap {{ max-width:940px; margin:22px auto; padding:0 22px; }}
  .card {{ background:var(--card); border:1px solid var(--line); border-radius:14px;
           padding:18px 20px; box-shadow:0 4px 14px rgba(11,32,38,.09); margin-bottom:18px; }}
  table {{ width:100%; border-collapse:collapse; font-size:13pt; }}
  th,td {{ text-align:left; padding:9px 11px; border-bottom:1px solid var(--line); }}
  th {{ font-size:10.5pt; text-transform:uppercase; letter-spacing:.04em; color:#5A6F77; }}
  a.edit {{ color:var(--accent); font-weight:700; text-decoration:none; }}
  form.edit {{ display:grid; grid-template-columns:150px 1fr; gap:12px 14px; align-items:center; }}
  label {{ font-size:12pt; font-weight:700; color:#5A6F77; }}
  input,select,textarea {{ font-size:13pt; padding:8px 11px; border:1px solid var(--line); border-radius:9px; width:100%; }}
  button {{ font-size:12.5pt; font-weight:700; padding:9px 18px; border:none; border-radius:9px;
            background:var(--accent); color:#fff; cursor:pointer; }}
  .pill {{ display:inline-block; font-size:10pt; font-weight:700; padding:2px 9px; border-radius:999px;
           background:#F1EBFA; color:#7A4FBF; }}
  .nav a {{ color:var(--accent); font-weight:700; text-decoration:none; margin-right:16px; font-size:12.5pt; }}
  .diff {{ font-size:13pt; }} .diff .yes {{ color:#00794F; font-weight:700; }} .diff .no {{ color:#98102A; font-weight:700; }}
</style></head><body>
<div class="bar"><h1>{APP_TITLE}</h1><span class="env">{tag}</span></div>
<div class="wrap"><div class="nav"><a href="/">Orders</a><a href="/schema">Compare schema to parent</a></div>{inner}</div>
</body></html>"""


@app.get("/", response_class=HTMLResponse)
def orders_list(saved: int = 0):
    with pool.connection() as conn:
        with conn.cursor() as cur:
            cols = ["order_id", "customer_id", "order_total_usd", "status"] + _live_v2_cols(cur)
            # Sort most-recently-changed first so an edit jumps to the top row,
            # like a real admin console. updated_at is a base column on the branch
            # (added by the deploy manager); rows never edited have NULL and sort last.
            cur.execute(
                f"SELECT {', '.join(cols)} FROM {TABLE} "
                "ORDER BY updated_at DESC NULLS LAST, order_id LIMIT 25")
            rows = cur.fetchall()
    head = "".join(f"<th>{c}</th>" for c in cols) + "<th></th>"
    body = "".join(
        "<tr>" + "".join(f"<td>{'' if v is None else v}</td>" for v in r)
        + f'<td><a class="edit" href="/order/{r[0]}">Edit</a></td></tr>'
        for r in rows
    )
    note = ('<p class="pill">v2 schema: priority + fulfillment_note</p>'
            if IS_V2 else '<p style="color:#5A6F77;font-size:12pt">v1 schema. The dev-v2 app adds more fields.</p>')
    banner = (f'<div style="background:#E6F5EE;border:1px solid #A7E3C6;border-radius:10px;'
              f'padding:11px 16px;margin-bottom:14px;font-size:13pt;color:#00794F;font-weight:700;">'
              f'&#10003; Order {saved} saved to the {BRANCH} branch.</div>') if saved else ""
    return _page(f'{banner}<div class="card">{note}<table><tr>{head}</tr>{body}</table></div>')


@app.get("/order/{oid}", response_class=HTMLResponse)
def order_edit(oid: int):
    with pool.connection() as conn:
        with conn.cursor() as cur:
            live_v2 = _live_v2_cols(cur)
            cols = ["order_id", "customer_id", "order_total_usd", "status"] + live_v2
            cur.execute(f"SELECT {', '.join(cols)} FROM {TABLE} WHERE order_id = %s", (oid,))
            row = cur.fetchone()
    if not row:
        return _page('<div class="card">No such order.</div>')
    vals = dict(zip(cols, row))
    fields = (
        f'<label>Order ID</label><div>{vals["order_id"]}</div>'
        f'<label>Customer</label><div>{vals["customer_id"]}</div>'
        f'<label>Total (USD)</label><div>{vals["order_total_usd"]}</div>'
        f'<label>Status</label><input name="status" value="{vals.get("status") or ""}">'
    )
    if "priority" in live_v2:
        cur_p = vals.get("priority") or "normal"
        opts = "".join(f'<option{" selected" if p==cur_p else ""}>{p}</option>' for p in ["low","normal","high","urgent"])
        fields += f'<label>Priority</label><select name="priority">{opts}</select>'
    if "fulfillment_note" in live_v2:
        fields += f'<label>Fulfillment note</label><textarea name="fulfillment_note" rows="2">{vals.get("fulfillment_note") or ""}</textarea>'
    return _page(
        f'<div class="card"><h2 style="margin-top:0">Edit order {oid}</h2>'
        f'<form class="edit" action="/order/{oid}" method="post">{fields}'
        f'<div></div><div><button type="submit">Save changes</button></div></form>'
        f'<p style="color:#5A6F77;font-size:11.5pt;margin-top:14px">This saves to the '
        f'<strong>{BRANCH}</strong> branch only. The other app&rsquo;s branch is untouched.</p></div>')


@app.post("/order/{oid}")
def order_save(oid: int, status: str = Form(""), priority: str = Form(None), fulfillment_note: str = Form(None)):
    with pool.connection() as conn:
        with conn.cursor() as cur:
            live_v2 = _live_v2_cols(cur)
            # Stamp updated_at so this row sorts to the top of the list on return.
            sets, params = ["status = %s", "updated_at = now()"], [status]
            if "priority" in live_v2 and priority is not None:
                sets.append("priority = %s"); params.append(priority)
            if "fulfillment_note" in live_v2 and fulfillment_note is not None:
                sets.append("fulfillment_note = %s"); params.append(fulfillment_note)
            params.append(oid)
            cur.execute(f"UPDATE {TABLE} SET {', '.join(sets)} WHERE order_id = %s", params)
        conn.commit()
    # Confirm the save and return to the orders list (a real admin flow).
    return RedirectResponse(url=f"/?saved={oid}", status_code=303)


@app.get("/schema", response_class=HTMLResponse)
def schema_compare():
    """Compare THIS branch's columns against the parent (production) branch, so
    you can see which v2 fields exist here but not yet in production."""
    with pool.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                f"WHERE table_name = %s ORDER BY ordinal_position", (TABLE,))
            here = [r[0] for r in cur.fetchall()]
    rows = "".join(
        f'<tr><td>{c}</td>'
        f'<td class="{"yes" if c in here else "no"}">{"present" if c in here else "missing"}</td>'
        f'<td>{"base" if c not in V2_COLS else "v2 addition"}</td></tr>'
        for c in (here + [c for c in V2_COLS if c not in here])
    )
    hint = ("These v2 columns exist on this dev branch. They reach production by re-running "
            "the same migration against the production branch (there is no branch merge), "
            "after which the prod-v1 app shows them too."
            if IS_V2 else
            "This is the production schema. When the v2 feature graduates, the migration is "
            "re-run here and these columns appear.")
    return _page(
        f'<div class="card"><h2 style="margin-top:0">Schema on <code>{BRANCH}</code></h2>'
        f'<table class="diff"><tr><th>Column</th><th>On this branch</th><th>Origin</th></tr>{rows}</table>'
        f'<p style="color:#5A6F77;font-size:12pt;margin-top:14px">{hint}</p></div>')
