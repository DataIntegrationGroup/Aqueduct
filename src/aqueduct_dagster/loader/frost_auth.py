"""
Resolves the FROST service root URL and, when that URL is remote, authenticates
to it with a Google-signed OIDC ID token. Will also authenticate against FROST
service with Basic Auth with credential received from secret.

Why: If deployed with private access only, production FROST runs on Cloud Run
behind IAM, requiring a `X-Serverless-Authorization: Bearer <id_token>` header;
local `docker compose` FROST has no auth. Both go through this loader, so the auth
decision derives from the resolved host, not a separate mode flag that could drift
from the URL:
**localhost gets no auth, anything else gets a token and must perform basic auth.**

The ID token comes from ADC (bootstrapped by shared/gcp_auth.py from
GCP_SERVICE_ACCOUNT_KEY_B64), via a `roles/run.invoker` binding on the same
service account that already reaches GCS and Secret Manager.

If deployed with public access only, the FROST service implements Basic Auth to
ensure that writes are only performed with clients that authenticate with a user
profile that has write permissions, requiring a "Authorization: Basic <auth_string>"
header; local 'docker compose' FROST does not have Basic Auth.

Credentials for Basic Auth come from a secret, the name of which is provided
in `.dlt/config.toml`, consisting of a username and password. If no secret is
provided then the Basic Auth header is skipped and only the Cloud Run auth is
used.

Two library constraints:
  * `SensorThingsService.auth_handler` requires an `AuthHandler` instance, so
    `IdTokenAuthHandler` subclasses it despite sharing none of its behavior —
    `add_auth_header()`'s return value just needs to satisfy `requests`' `AuthBase`.
  * `shared/http.py`'s `BearerAuth` is `httpx.Auth`; `frost_sta_client` uses
    `requests`. Incompatible protocols, hence a second implementation here.
"""

from __future__ import annotations

import base64
import json
import logging
import os
from urllib.parse import urlparse

import google.auth.exceptions
import requests.auth
from frost_sta_client.service.auth_handler import AuthHandler
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2.id_token import fetch_id_token_credentials

from aqueduct_dagster.shared.config import load_config
from aqueduct_dagster.shared.gcp_auth import ENV_ADC_PATH, ENV_KEY_B64, ensure_adc, fetch_secret

logger = logging.getLogger(__name__)

#: Overrides `[destination.frost] service_root_url` in .dlt/config.toml. Set in
#: Dagster+ on the full deployment; docker-compose.yml already uses this name for
#: FROST's own serviceRootUrl, so one name describes "where FROST lives" everywhere.
ENV_FROST_URL = "FROST_SERVICE_ROOT_URL"

#: frost_sta_client builds entity URLs by appending directly to the service root,
#: so the version segment has to already be there.
_API_VERSION = "v1.1"

#: Hosts treated as a developer's local `docker compose` FROST, which has no auth.
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1", "0.0.0.0"}


class FrostAuthError(RuntimeError):
    """Raised when a remote FROST URL is configured but no ID token can be minted."""


def service_root_url() -> str:
    """Returns the FROST service root URL, `/v1.1` included. The env var wins
    over .dlt/config.toml, so a deployment can override the committed
    local-docker-compose default without anyone editing (and risking
    committing) the tracked file."""
    url = os.environ.get(ENV_FROST_URL) or load_config()["destination"]["frost"]["service_root_url"]
    url = url.rstrip("/")
    if not url.endswith(f"/{_API_VERSION}"):
        url = f"{url}/{_API_VERSION}"
    return url


def _is_local(url: str) -> bool:
    return (urlparse(url).hostname or "") in _LOCAL_HOSTS


def _audience(url: str) -> str:
    """The `aud` claim Cloud Run expects — service origin, no path. Including
    `/FROST-Server/v1.1` produces a token Cloud Run rejects with a 403
    indistinguishable from a missing IAM binding, so derive it, don't hand-write it."""
    parts = urlparse(url)
    return f"{parts.scheme}://{parts.netloc}"


class _IdTokenBearerAuth(requests.auth.AuthBase):
    """Attaches a Google ID token, refreshing when expired. ID tokens last an
    hour and a backfill can post longer, so a token fetched once at
    construction would fail mid-run. `credentials.valid` is False both
    pre-first-refresh and once within google-auth's expiry threshold, so one
    check covers both."""

    def __init__(
        self,
        credentials: object,
        username: str | None,
        password: str | None,
        request: GoogleAuthRequest,
    ) -> None:
        self._credentials = credentials
        self._request = request
        self._username = username
        self._password = password

    def __call__(self, r: requests.PreparedRequest) -> requests.PreparedRequest:
        if not self._credentials.valid:  # type: ignore[attr-defined]
            self._credentials.refresh(self._request)  # type: ignore[attr-defined]
        r.headers["X-Serverless-Authorization"] = f"Bearer {self._credentials.token}"  # type: ignore[attr-defined]
        if self._username and self._password:
            r.headers["Authorization"] = (
                f"Basic {base64.b64encode(f'{self._username}:{self._password}'.encode()).decode()}"
            )
        return r


class IdTokenAuthHandler(AuthHandler):
    """AuthHandler subclass supplying ID-token auth and BasicAuth if supplied via secret.
    Subclassing is required (auth_handler's setter does an isinstance check), not stylistic"""

    def __init__(
        self,
        credentials: object,
        username: str | None,
        password: str | None,
        request: GoogleAuthRequest,
    ) -> None:
        super().__init__()
        self._auth = _IdTokenBearerAuth(credentials, username, password, request)

    def add_auth_header(self) -> requests.auth.AuthBase:
        return self._auth


def resolve_frost_auth(gcp_secret: str) -> tuple[str, str]:
    """
    Fetches secret from secret manager to get credentials to authenticate against FROST service Basic Auth
    """
    payload = json.loads(fetch_secret(gcp_secret))
    if payload["username"] is None or payload["username"] == "":
        raise Exception(f"Error reading secret {gcp_secret}: username field not found or is empty")
    if payload["password"] is None or payload["password"] == "":
        raise Exception(f"Error reading secret {gcp_secret}: password field not found or is empty")
    return payload["username"], payload["password"]


def attach_id_token_auth(service: object, url: str) -> bool:
    """Gives `service` an ID-token auth handler, unless `url` is local. Returns
    True if attached. Raises FrostAuthError when a remote URL has no mintable
    ID token — failing here names the cause, instead of an opaque 403 later."""
    if _is_local(url):
        logger.info("FROST at %s is local — no authentication attached.", url)
        return False

    ensure_adc()
    audience = _audience(url)
    try:
        credentials = fetch_id_token_credentials(audience)
    except google.auth.exceptions.DefaultCredentialsError as exc:
        raise FrostAuthError(
            f"Cannot mint an ID token for {audience}. ID tokens require service "
            f"account credentials: set {ENV_KEY_B64} to a base64-encoded key, or "
            f"point {ENV_ADC_PATH} at a key file. Note that user credentials from "
            f"`gcloud auth application-default login` cannot mint ID tokens."
        ) from exc
    try:
        gcp_secret = load_config()["destination"]["frost"].get("gcp_secret") or None
    except Exception as exc:
        raise FrostAuthError(
            "Failed to load config for FROST basic auth secret. Make sure to set `destination.frost.gcp_secret` in "
            "config.toml to a valid secret in Secret Manager."
        ) from exc
    try:
        if gcp_secret is not None and isinstance(gcp_secret, str) and gcp_secret != "":
            username, password = resolve_frost_auth(gcp_secret)
        else:
            username, password = None, None
    except Exception as exc:
        raise FrostAuthError(
            f"Failed to fetch FROST basic auth credentials from secret {gcp_secret}. Make sure provided secret "
            f"exists, is well formed JSON, and contains username and password fields."
            f"\nCause: {exc.__cause__}"
        ) from exc
    if username is None:
        # Logged once per attach rather than on every request: a backfill would
        # otherwise emit one warning per POST.
        logger.warning(
            "No FROST basic auth credentials configured ([destination.frost] gcp_secret): "
            "reads will work, but writes will be rejected if FROST has BasicAuth enabled."
        )

    service.auth_handler = IdTokenAuthHandler(credentials, username, password, GoogleAuthRequest())  # type: ignore[attr-defined]
    logger.info("FROST at %s is remote — ID token auth attached (aud=%s).", url, audience)
    return True
