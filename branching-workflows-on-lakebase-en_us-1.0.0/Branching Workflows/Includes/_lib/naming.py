"""Centralized naming for per-user curriculum resources.

Single source of truth for every constrained, per-user-unique resource name
the curriculum provisions: Lakebase projects, Databricks Apps, and Feature
Engineering online stores. Readable Tier-1 names (UC schema, notebook titles,
display_name) are NOT built here -- those come straight from config and are
bounded only by the 255-char UC limit.

Design (see naming standardization map):

  Tier-2 form:  lb-{course_slug}-{role}-{email_slug}
    - "lb-" is a namespace prefix meaning *Lakebase* (NOT a course number).
      It groups all curriculum resources and gives cleanup a startswith("lb-")
      filter.
    - course_slug: the per-course DNS-safe slug from config (e.g. "realtime-serving").
    - role: "demo" | "lab" | "store" (matches how each resource is created).
    - email_slug: the learner's email local-part, DNS-safe.

  App form:     lb-app-{email_slug}
    - Only one course (LB-401) deploys an App, so it needs per-USER uniqueness
      only -- no course_slug. Databricks App names have a tighter limit than
      Postgres identifiers, so the app has its own smaller cap.

Byte budgets (verified):
    POSTGRES_CAP = 63   Lakebase project / online store (Postgres NAMEDATALEN-1)
    APP_CAP      = 30   Databricks App name (assumed-safe target; verify at go-live)

Tail-keep fallback: if a name would exceed its cap, keep the TAIL of the email
slug (drops the shared, zero-entropy "labuser" boilerplate; preserves the
unique student id + session token) rather than the head.
"""

import re

NAMESPACE = "lb"
POSTGRES_CAP = 63
APP_CAP = 30


def email_to_slug(email: str, cap: int | None = None) -> str:
    """Convert an email local-part into a DNS-safe slug.

    Lowercase letters / digits / single hyphens, must end alphanumeric.
    When `cap` is given and the slug is longer, keep the TAIL (the unique
    trailing student id + session token), not the head boilerplate. Falls
    back to 'demo' if the slug ends up empty.
    """
    local_part = email.split("@")[0].lower()
    slug = re.sub(r"[^a-z0-9]+", "-", local_part).strip("-")
    if cap is not None and len(slug) > cap:
        slug = slug[-cap:].strip("-")
    return slug or "demo"


def _assemble(prefix: str, email: str, cap: int) -> str:
    """Build `{prefix}{email_slug}` fitting `cap`, shrinking the email tail.

    `prefix` must already end with the separator (e.g. "lb-realtime-serving-demo-").
    """
    budget = cap - len(prefix)
    if budget < 1:
        raise ValueError(
            f"prefix {prefix!r} ({len(prefix)} chars) leaves no room under cap {cap}"
        )
    slug = email_to_slug(email, cap=budget)
    return f"{prefix}{slug}"


def project_name(course_slug: str, email: str, role: str = "demo") -> str:
    """Lakebase project id: lb-{course_slug}-{role}-{email_slug} (<=63 bytes).

    role is typically "demo" (lecture-side) or "lab".
    """
    prefix = f"{NAMESPACE}-{course_slug}-{role}-"
    return _assemble(prefix, email, POSTGRES_CAP)


def online_store_name(course_slug: str, email: str) -> str:
    """FE online store name: lb-{course_slug}-store-{email_slug} (<=63 bytes)."""
    prefix = f"{NAMESPACE}-{course_slug}-store-"
    return _assemble(prefix, email, POSTGRES_CAP)


def app_name(email: str) -> str:
    """Databricks App name: lb-app-{email_slug} (<=30 chars).

    Course-independent: legacy single-app name (LB-401 origin). Kept for the
    original OrderOps app. New app-integrated courses use course_app_name so
    several courses can each deploy an app without colliding per user.
    """
    prefix = f"{NAMESPACE}-app-"
    return _assemble(prefix, email, APP_CAP)


def course_app_name(course_tag: str, email: str) -> str:
    """Databricks App name for an app-integrated course: lb-{course_tag}-{email_slug}.

    course_tag is a short, number-free course marker (e.g. "prodops",
    "agentmem", "branching") so each course's per-user app name is distinct.
    Use a slug-style word, never the legacy course number. Fits the same
    <=30 char App cap.
    """
    prefix = f"{NAMESPACE}-{course_tag}-"
    return _assemble(prefix, email, APP_CAP)


def named_app(app_slug: str, email: str) -> str:
    """Databricks App name from a descriptive slug: {app_slug}-{email_slug}.

    For apps whose name should read like a product (e.g. "orderops-prod-v1"),
    not the lb-<tag> convention. The email slug is tail-truncated to fit the
    30-char App cap, so a long slug leaves less room for the email part.
    """
    prefix = f"{app_slug}-"
    return _assemble(prefix, email, APP_CAP)
