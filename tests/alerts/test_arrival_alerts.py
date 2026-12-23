"""The ready-made alert "Narratives arriving in [language]" (docs/location-alerts-decisions.md):
the setting per person, which narratives it reports, once only, and its section at the
top of the daily e-mail."""

from datetime import datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from litestar import Litestar
from litestar.testing import AsyncTestClient
from psycopg.types.json import Jsonb
from pytest import MonkeyPatch, fixture

import core.alerts.service as alert_service_module
from core.alerts.models import AlertRuleInput, ArrivalAlertInput
from core.alerts.repo import AlertRepository
from core.alerts.service import AlertService
from core.auth.models import Organisation
from core.auth.service import AuthService
from tests.alerts.test_alerts import FakeEmailer, person, sql
from tests.auth.conftest import create_organisation

Client = AsyncTestClient[Litestar]

TABLES = [
    "arrival_alert_reports",
    "arrival_alerts",
    "alert_rule_reports",
    "alert_rule_conditions",
    "alert_rules",
    "videos",
    "video_claims",
    "narratives",
    "claim_narratives",
    "narrative_analysis_indicators",
]


@fixture
def tables_to_truncate() -> list[str]:
    return TABLES


@fixture
async def auth_service(conn_factory: Any) -> AuthService:
    return AuthService(conn_factory)


@fixture
async def organisation(auth_service: AuthService) -> Organisation:
    return await create_organisation(auth_service, short_name=f"org-{uuid4().hex[:6]}", language="es")


@fixture
def emailer(monkeypatch: MonkeyPatch) -> FakeEmailer:
    fake = FakeEmailer()

    async def get_fake() -> FakeEmailer:
        return fake

    monkeypatch.setattr(alert_service_module, "get_emailer", get_fake)
    return fake


@fixture
async def clean(conn_factory: Any) -> None:
    async with conn_factory() as conn:
        await conn.execute("TRUNCATE " + ", ".join(TABLES) + " CASCADE")


class World:
    """Videos, claims and narratives with times relative to now."""

    def __init__(self, conn_factory: Any, now: datetime) -> None:
        self.conn_factory = conn_factory
        self.now = now

    @classmethod
    async def start(cls, conn_factory: Any) -> "World":
        [row] = await sql(conn_factory, "SELECT LOCALTIMESTAMP AS now")
        return cls(conn_factory, row["now"])

    async def video(self, title: str) -> UUID:
        video_id = uuid4()
        await sql(
            self.conn_factory,
            """
            INSERT INTO videos (id, title, description, platform, source_url, destination_path, channel, uploaded_at, metadata)
            VALUES (%s, %s, '', 'tiktok', %s, '', 'chan', %s, '{}')
            """,
            (video_id, title, f"https://example.org/{video_id}", self.now),
        )
        return video_id

    async def narrative(
        self, title: str, age: timedelta, spread: str | None = "early_surge", acceleration: float | None = None
    ) -> UUID:
        narrative_id = uuid4()
        await sql(
            self.conn_factory,
            "INSERT INTO narratives (id, title, description, created_at, spread_pattern) VALUES (%s, %s, '', %s, %s)",
            (narrative_id, title, self.now - age, spread),
        )
        if acceleration is not None:
            await sql(
                self.conn_factory,
                """
                INSERT INTO narrative_analysis_indicators (narrative_id, indicator_value, indicator_type, metadata, calculated_at)
                VALUES (%s, 1, 'acceleration_rate', %s, %s)
                """,
                (narrative_id, Jsonb({"percentile": acceleration}), self.now - timedelta(hours=8)),
            )
        return narrative_id

    async def claim(
        self, narrative_id: UUID, language: str, ago: timedelta, video_id: UUID | None = None, start: float = 12
    ) -> UUID:
        video_id = video_id or await self.video("Some video")
        claim_id = uuid4()
        await sql(
            self.conn_factory,
            """
            INSERT INTO video_claims (id, video_id, claim, start_time_s, metadata, created_at)
            VALUES (%s, %s, 'A claim', %s, %s, %s)
            """,
            (claim_id, video_id, start, Jsonb({"language": language}), self.now - ago),
        )
        await sql(
            self.conn_factory,
            "INSERT INTO claim_narratives (claim_id, narrative_id) VALUES (%s, %s)",
            (claim_id, narrative_id),
        )
        return claim_id


async def checked_since(conn_factory: Any, user_id: UUID, ago: timedelta) -> None:
    await sql(
        conn_factory,
        "UPDATE arrival_alerts SET checked_until = CURRENT_TIMESTAMP - %s::interval WHERE user_id = %s",
        (f"{int(ago.total_seconds())} seconds", user_id),
    )


DAY = timedelta(days=1)
HOUR = timedelta(hours=1)


# The setting -----------------------------------------------------------------------


async def test_off_by_default_in_the_organisations_language(
    auth_client: Client, auth_service: AuthService, organisation: Organisation
) -> None:
    alice = await person(auth_service, organisation)
    bob = await person(auth_service, organisation)

    got = (await auth_client.get("/api/alerts/arrivals", headers=alice.headers)).json()["data"]
    assert got == {
        "enabled": False,
        "language": "es",
        "follows_organisation": True,
        "organisation_language": "es",
        "last_match_at": None,
    }

    response = await auth_client.put("/api/alerts/arrivals", json={"enabled": True}, headers=alice.headers)
    assert response.status_code == 200, response.text
    assert response.json()["data"]["enabled"] is True

    response = await auth_client.put(
        "/api/alerts/arrivals", json={"enabled": True, "language": "pt"}, headers=alice.headers
    )
    assert response.json()["data"] == {
        "enabled": True,
        "language": "pt",
        "follows_organisation": False,
        "organisation_language": "es",
        "last_match_at": None,
    }

    # Per person
    assert (await auth_client.get("/api/alerts/arrivals", headers=bob.headers)).json()["data"]["enabled"] is False

    # Back to the organisation's
    response = await auth_client.put(
        "/api/alerts/arrivals", json={"enabled": True, "language": None}, headers=alice.headers
    )
    assert response.json()["data"]["language"] == "es"
    assert response.json()["data"]["follows_organisation"] is True

    for bad in ({"enabled": True, "language": "spanish"}, {"language": "es"}):
        response = await auth_client.put("/api/alerts/arrivals", json=bad, headers=alice.headers)
        assert response.status_code == 400, bad


async def test_switching_it_on_or_changing_language_checks_from_now(
    conn_factory: Any, auth_service: AuthService, organisation: Organisation, clean: None
) -> None:
    alice = await person(auth_service, organisation)
    service = AlertService(conn_factory)
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True))
    await checked_since(conn_factory, alice.id, DAY)

    async def checked_until() -> datetime:
        [row] = await sql(conn_factory, "SELECT checked_until FROM arrival_alerts WHERE user_id = %s", (alice.id,))
        return row["checked_until"]

    before = await checked_until()
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True, language="es"))
    assert await checked_until() == before  # same language, still on
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True, language="pt"))
    assert await checked_until() > before


# What it reports ---------------------------------------------------------------------


async def test_reports_existing_narratives_arriving_in_the_language_once(
    conn_factory: Any, auth_service: AuthService, organisation: Organisation, clean: None, emailer: FakeEmailer
) -> None:
    alice = await person(auth_service, organisation)
    bob = await person(auth_service, organisation)  # never switches it on
    service = AlertService(conn_factory)
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True))
    await checked_since(conn_factory, alice.id, DAY)
    w = await World.start(conn_factory)

    arriving = await w.narrative("Arriving slowly", 200 * DAY, acceleration=0.6)
    await w.claim(arriving, "en", 30 * DAY)
    await w.claim(arriving, "en", 20 * DAY)
    await w.claim(arriving, "de", 10 * DAY)
    video = await w.video("Video with two")
    await w.claim(arriving, "es", 3 * HOUR, video, start=95)

    faster = await w.narrative("Arriving fast", 5 * DAY, acceleration=0.9)
    await w.claim(faster, "fr", 4 * DAY)
    other_video = await w.video("Fast video")
    await w.claim(faster, "es", 5 * HOUR, other_video, start=40)

    # Not reported: already in Spanish, viral, created since the last check, no
    # Spanish claim since then, or one ingested in the last hour
    already = await w.narrative("Already in Spanish", 50 * DAY)
    await w.claim(already, "es", 3 * DAY)
    await w.claim(already, "es", 2 * HOUR)
    viral = await w.narrative("Viral", 50 * DAY, spread="viral")
    await w.claim(viral, "en", 3 * DAY)
    await w.claim(viral, "es", 2 * HOUR)
    new = await w.narrative("Brand new", 10 * HOUR)
    await w.claim(new, "es", 2 * HOUR)
    quiet = await w.narrative("Quiet", 50 * DAY)
    await w.claim(quiet, "en", 2 * HOUR)
    too_recent = await w.narrative("Too recent", 50 * DAY)
    await w.claim(too_recent, "es", timedelta(minutes=20))

    preview = await service.arrival_preview(organisation.id, alice.id)
    assert [n.title for n in preview.narratives] == ["Arriving fast", "Arriving slowly"]
    assert preview.narratives[1].link == f"/narratives/{arriving}"
    assert (await service.arrival_preview(organisation.id, bob.id)).narratives == []

    assert await service.send_digests() == (1, 1)
    [(_, subject, html)] = emailer.sent
    assert subject == "2 narratives arriving in Spanish"
    assert "Narratives arriving in Spanish" in html
    assert "<strong>Arriving slowly</strong>" in html
    assert "&middot; 6 months old</span>" in html
    assert "already in" not in html
    assert f"/narratives/{arriving}" in html
    assert "Video" not in html and "/videos/" not in html  # no videos
    assert html.index("Arriving fast") < html.index("Arriving slowly")
    assert "A claim" not in html  # claims aren't shown

    got = await service.get_arrival(organisation.id, alice.id)
    assert got.last_match_at is not None

    # Once only
    assert await service.send_digests() == (0, 0)


async def test_at_the_top_of_the_email_with_the_persons_alerts(
    conn_factory: Any, auth_service: AuthService, organisation: Organisation, clean: None, emailer: FakeEmailer
) -> None:
    alice = await person(auth_service, organisation)
    service = AlertService(conn_factory)
    await service.create(
        organisation.id,
        alice.id,
        AlertRuleInput(name="Spanish claims", conditions=[{"type": "new_claim", "filters": {"language": ["es"]}}]),
    )
    await sql(conn_factory, "UPDATE alert_rules SET counting_since = CURRENT_TIMESTAMP - interval '1 day'")
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True))
    await checked_since(conn_factory, alice.id, DAY)
    w = await World.start(conn_factory)
    arriving = await w.narrative("Moving west", 90 * DAY, acceleration=0.7)
    await w.claim(arriving, "en", 60 * DAY)
    await w.claim(arriving, "es", 2 * HOUR)

    assert await service.send_digests() == (1, 2)
    [(_, subject, html)] = emailer.sent
    assert subject == "1 narrative arriving in Spanish · 1 alert triggered"
    assert html.index("Narratives arriving in Spanish") < html.index("Alert: Spanish claims")


async def test_its_language_follows_the_organisation(
    conn_factory: Any, auth_service: AuthService, organisation: Organisation, clean: None, emailer: FakeEmailer
) -> None:
    alice = await person(auth_service, organisation)
    service = AlertService(conn_factory)
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True))
    await checked_since(conn_factory, alice.id, DAY)
    await sql(conn_factory, "UPDATE organisations SET language = 'el' WHERE id = %s", (organisation.id,))
    w = await World.start(conn_factory)
    arriving = await w.narrative("Heading to Greece", 90 * DAY)
    await w.claim(arriving, "es", 60 * DAY)
    await w.claim(arriving, "el", 2 * HOUR)

    assert await service.send_digests() == (1, 1)
    assert emailer.sent[0][1] == "1 narrative arriving in Greek"


# Its failures don't stop the rest of the e-mail ----------------------------------------


async def _alice_with_both(conn_factory: Any, auth_service: AuthService, organisation: Organisation) -> Any:
    alice = await person(auth_service, organisation)
    service = AlertService(conn_factory)
    await service.create(
        organisation.id,
        alice.id,
        AlertRuleInput(name="Spanish claims", conditions=[{"type": "new_claim", "filters": {"language": ["es"]}}]),
    )
    await sql(conn_factory, "UPDATE alert_rules SET counting_since = CURRENT_TIMESTAMP - interval '1 day'")
    await service.save_arrival(organisation.id, alice.id, ArrivalAlertInput(enabled=True))
    await checked_since(conn_factory, alice.id, DAY)
    w = await World.start(conn_factory)
    arriving = await w.narrative("Moving west", 90 * DAY, acceleration=0.7)
    await w.claim(arriving, "en", 60 * DAY)
    await w.claim(arriving, "es", 2 * HOUR)
    return alice, service


async def checked_until(conn_factory: Any, user_id: UUID) -> datetime:
    [row] = await sql(conn_factory, "SELECT checked_until FROM arrival_alerts WHERE user_id = %s", (user_id,))
    return row["checked_until"]


async def test_if_finding_them_fails_the_email_goes_without_them(
    conn_factory: Any,
    auth_service: AuthService,
    organisation: Organisation,
    clean: None,
    emailer: FakeEmailer,
    monkeypatch: MonkeyPatch,
) -> None:
    alice, service = await _alice_with_both(conn_factory, auth_service, organisation)
    before = await checked_until(conn_factory, alice.id)

    async def broken(*args: Any) -> None:
        raise RuntimeError("boom")

    with monkeypatch.context() as m:
        m.setattr(AlertRepository, "arrivals", broken)
        assert await service.send_digests() == (1, 1)
    [(_, subject, html)] = emailer.sent
    assert subject == "1 alert triggered"
    assert "Narratives arriving" not in html
    assert await checked_until(conn_factory, alice.id) == before

    # What it missed goes out next time
    assert await service.send_digests() == (1, 1)
    assert emailer.sent[1][1] == "1 narrative arriving in Spanish"


async def test_if_recording_them_fails_the_email_goes_without_them(
    conn_factory: Any,
    auth_service: AuthService,
    organisation: Organisation,
    clean: None,
    emailer: FakeEmailer,
    monkeypatch: MonkeyPatch,
) -> None:
    alice, service = await _alice_with_both(conn_factory, auth_service, organisation)
    before = await checked_until(conn_factory, alice.id)

    async def broken(self: AlertRepository, *args: Any) -> None:
        # A failed statement aborts the transaction, as a real failure would
        await self._session.execute("SELECT 1 / 0")

    with monkeypatch.context() as m:
        m.setattr(AlertRepository, "record_arrivals", broken)
        assert await service.send_digests() == (1, 1)
    [(_, subject, html)] = emailer.sent
    assert subject == "1 alert triggered"
    assert "Narratives arriving" not in html
    # The rest of the e-mail was recorded; the arrivals weren't
    assert await sql(conn_factory, "SELECT 1 FROM alert_rule_reports")
    assert await sql(conn_factory, "SELECT 1 FROM arrival_alert_reports") == []
    assert await checked_until(conn_factory, alice.id) == before

    assert await service.send_digests() == (1, 1)
    assert emailer.sent[1][1] == "1 narrative arriving in Spanish"
