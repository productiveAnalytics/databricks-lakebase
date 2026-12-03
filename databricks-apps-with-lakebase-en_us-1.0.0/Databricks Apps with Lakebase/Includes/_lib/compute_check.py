import os


def _serverless_version_check(version_number: str) -> bool:
    """Check whether the current compute matches the requested Serverless version.

    Accepts version_number in either the user-facing form ('V5', 'v5') or the
    raw client form ('5'). Databricks exposes the runtime via the
    DATABRICKS_RUNTIME_VERSION env var, which on Serverless looks like
    'client.5.x' (the leading number is the Serverless major version) and on
    classic compute looks like '14.3.x' or '17.0.x' (raw DBR version).

    Returns True only when the workspace is Serverless AND the major version
    matches.
    """
    is_serverless = os.environ.get('IS_SERVERLESS', '')
    runtime_version = os.environ.get('DATABRICKS_RUNTIME_VERSION', '')

    if is_serverless != 'TRUE':
        return False

    # Strip any leading 'V' or 'v' so 'V5', 'v5', and '5' all behave the same.
    clean = str(version_number).lstrip('Vv')
    return runtime_version.startswith(f'client.{clean}.')