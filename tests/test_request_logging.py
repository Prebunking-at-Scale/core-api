import json

from litestar import Litestar, post
from litestar.plugins.structlog import StructlogPlugin
from litestar.testing import TestClient
from pytest import CaptureFixture

import core.app


@post("/echo")
async def echo(data: dict[str, str]) -> dict[str, str]:
    return data


def test_request_logs_leave_out_bodies_headers_cookies_and_query(
    capfd: CaptureFixture[str],
) -> None:
    app = Litestar(
        route_handlers=[echo],
        plugins=[core.app.app.plugins.get(StructlogPlugin)],
    )
    with TestClient(app) as client:
        client.post(
            "/echo?email=someone@example.org",
            json={"password": "body-secret"},
            headers={"X-API-TOKEN": "header-secret"},
            cookies={"c": "cookie-secret"},
        )

    logs = []
    for line in capfd.readouterr().out.splitlines():
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if entry.get("event") in ("HTTP Request", "HTTP Response"):
            logs.append(line)

    assert len(logs) == 2
    for line in logs:
        for secret in (
            "someone@example.org",
            "body-secret",
            "header-secret",
            "cookie-secret",
        ):
            assert secret not in line
