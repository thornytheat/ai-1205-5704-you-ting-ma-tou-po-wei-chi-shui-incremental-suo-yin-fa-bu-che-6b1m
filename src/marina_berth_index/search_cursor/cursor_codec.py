"""HMAC-signed opaque encoding/decoding for resumable search cursor tokens."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json

from ..core.harbor_wal import MarinaIndexError, ReasonCode
from .contracts import SearchCursor


class CursorTokenCodec:
    """Serialize :class:`SearchCursor` into tamper-evident opaque base64 tokens.

    The token is ``base64url(json_payload).base64url(hmac_sha256)`` using a
    per-store secret. A forged or truncated token fails signature verification
    and is rejected with ``SEARCH_CURSOR_INVALID`` rather than trusted.
    """

    def __init__(self, secret: bytes | str) -> None:
        self._secret = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)

    def _sign(self, payload: dict[str, object]) -> str:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        digest = hmac.new(self._secret, body.encode("utf-8"), hashlib.sha256).digest()
        return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")

    def sign(self, cursor: SearchCursor) -> str:
        """Return the canonical HMAC signature for a cursor's unsigned fence payload."""
        payload = {k: v for k, v in cursor.to_token_payload().items() if k != "signature"}
        return self._sign(payload)

    def encode(self, cursor: SearchCursor) -> str:
        payload = cursor.to_token_payload()
        payload["signature"] = self.sign(cursor)
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        token = base64.urlsafe_b64encode(body.encode("utf-8")).rstrip(b"=").decode("ascii")
        return f"{token}.{payload['signature']}"

    def decode(self, token: str) -> SearchCursor:
        if not token or not isinstance(token, str) or token.count(".") != 1:
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                "Search cursor token must be a signed opaque string",
            )
        encoded_body, provided_signature = token.split(".", 1)
        try:
            padded = encoded_body + "=" * (-len(encoded_body) % 4)
            raw = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                f"Undecodable search cursor token: {exc}",
            ) from exc

        try:
            cursor = SearchCursor.from_token_payload(raw)
        except ValueError as exc:
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                str(exc),
            ) from exc

        expected_payload = {
            k: v for k, v in cursor.to_token_payload().items() if k != "signature"
        }
        expected_signature = self._sign(expected_payload)
        if not hmac.compare_digest(expected_signature, provided_signature) or not hmac.compare_digest(
            expected_signature, cursor.signature
        ):
            raise MarinaIndexError(
                ReasonCode.SEARCH_CURSOR_INVALID,
                "Search cursor signature verification failed",
            )
        return cursor
