"""Rate limiting (bonus): generous sliding-window limits per actor.

Limits are deliberately high enough for the dispatch simulator
(100 riders pinging + polling, 300 orders in 2 minutes from one IP)
while still stopping abusive bursts. Buckets are keyed per rider /
per token where possible so one noisy actor cannot starve others.
Pure ASGI middleware so SSE streaming is never buffered.
"""
from __future__ import annotations

import hashlib
import re
import time
from collections import defaultdict, deque

from .errors import error_body

WINDOW_SECONDS = 60

# (path pattern, method or None, limit per minute, key strategy)
RULES = [
    (re.compile(r"^/api/riders/([^/]+)/location$"), "POST", 180, "rider"),
    (re.compile(r"^/api/riders/([^/]+)/offers"), None, 240, "rider"),
    (re.compile(r"^/api/orders$"), "POST", 600, "actor"),
    (re.compile(r"^/api/support/"), None, 120, "actor"),
    (re.compile(r"^/api/payments/webhook$"), "POST", 2000, "ip"),
    (re.compile(r"^/api/auth/"), "POST", 120, "ip"),
]
DEFAULT_LIMIT = 5000


class RateLimitMiddleware:
    def __init__(self, app):
        self.app = app
        self.hits: dict[str, deque] = defaultdict(deque)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        method = scope.get("method", "GET")
        if path in ("/health", "/api/health", "/docs", "/openapi.json") or path.endswith(
            "/track"
        ):
            await self.app(scope, receive, send)
            return

        headers = {
            k.decode().lower(): v.decode() for k, v in scope.get("headers", [])
        }
        client_ip = (scope.get("client") or ("unknown",))[0]

        limit = DEFAULT_LIMIT
        key = f"ip:{client_ip}:general"
        for pattern, rule_method, rule_limit, strategy in RULES:
            match = pattern.match(path)
            if match and (rule_method is None or rule_method == method):
                limit = rule_limit
                if strategy == "rider":
                    key = f"rider:{match.group(1)}:{path.rsplit('/', 1)[-1]}"
                elif strategy == "actor":
                    auth = headers.get("authorization", client_ip)
                    digest = hashlib.sha256(auth.encode()).hexdigest()[:16]
                    key = f"actor:{digest}:{path}"
                else:
                    key = f"ip:{client_ip}:{path}"
                break

        now = time.monotonic()
        bucket = self.hits[key]
        while bucket and bucket[0] <= now - WINDOW_SECONDS:
            bucket.popleft()
        if len(bucket) >= limit:
            body = error_body(
                "RATE_LIMITED", "Too many requests; please slow down"
            )
            import json

            payload = json.dumps(body).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 429,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"retry-after", b"60"),
                        (b"content-length", str(len(payload)).encode()),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": payload})
            return
        bucket.append(now)
        await self.app(scope, receive, send)
