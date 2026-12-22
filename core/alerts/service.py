import logging
from datetime import datetime
from typing import Any, AsyncContextManager
from uuid import UUID

from psycopg.rows import DictRow

from core.alerts.models import (
    CONNECTED_NARRATIVES_LIMIT,
    AlertRule,
    AlertRuleInput,
    ArrivalAlert,
    ArrivalAlertInput,
    ArrivalNarrative,
    ArrivalSection,
    DigestEntry,
    DigestItem,
    DigestNarrativeGroup,
    DigestSection,
    NarrativeOption,
)
from core.alerts.repo import AlertRepository
from core.alerts.summary import condition_summary
from core.alerts.validation import validate
from core.email import get_emailer
from core.email.messages import (
    alert_digest_message,
    arrival_section_html,
    arrival_subject,
)
from core.errors import NotFoundError
from core.uow import ConnectionFactory, uow

log = logging.getLogger(__name__)


def _section(found: dict[UUID, DigestItem]) -> DigestSection:
    items = list(found.values())
    return DigestSection(items=items, total=len(items))


def _arrival_alert(setting: DictRow) -> ArrivalAlert:
    return ArrivalAlert(
        enabled=setting["enabled"],
        language=setting["language"] or setting["organisation_language"],
        follows_organisation=setting["language"] is None,
        organisation_language=setting["organisation_language"],
        last_match_at=setting["last_match_at"],
    )


def _fastest_first(acceleration: float | None) -> float:
    return -acceleration if acceleration is not None else 1.0


# Candidates and their context, shared by everyone watching the same language from the
# same point in one run
ArrivalCache = dict[tuple[str, datetime], tuple[list[DictRow], dict[UUID, float]]]


class AlertService:
    def __init__(self, connection_factory: ConnectionFactory) -> None:
        self._connection_factory = connection_factory

    def repo(self) -> AsyncContextManager[AlertRepository]:
        return uow(AlertRepository, self._connection_factory)

    # The API: always the signed-in person's own alerts ----------------------------

    async def list_own(self, organisation_id: UUID, user_id: UUID) -> list[AlertRule]:
        async with self.repo() as repo:
            return await repo.list_own(organisation_id, user_id)

    async def get_own(self, organisation_id: UUID, user_id: UUID, alert_id: UUID) -> AlertRule:
        async with self.repo() as repo:
            alert = await repo.get_own(organisation_id, user_id, alert_id)
        if not alert:
            raise NotFoundError()
        return alert

    async def create(self, organisation_id: UUID, user_id: UUID, data: AlertRuleInput) -> AlertRule:
        name, conditions = validate(data)
        async with self.repo() as repo:
            alert_id = await repo.create(organisation_id, user_id, name, data.enabled, conditions)
            alert = await repo.get_own(organisation_id, user_id, alert_id)
        assert alert
        return alert

    async def replace(
        self, organisation_id: UUID, user_id: UUID, alert_id: UUID, data: AlertRuleInput
    ) -> AlertRule:
        name, conditions = validate(data)
        async with self.repo() as repo:
            current = await repo.get_own(organisation_id, user_id, alert_id)
            if not current:
                raise NotFoundError()
            before = [(c.type, c.narrative_id, c.filters) for c in current.conditions]
            after = [(c.type, c.narrative_id, c.filters) for c in conditions]
            # No backlog: new conditions, or enabling it again, start counting now
            restart = before != after or (data.enabled and not current.enabled)
            await repo.replace(alert_id, name, data.enabled, conditions, restart)
            alert = await repo.get_own(organisation_id, user_id, alert_id)
        assert alert
        return alert

    async def delete(self, organisation_id: UUID, user_id: UUID, alert_id: UUID) -> None:
        async with self.repo() as repo:
            if not await repo.get_own(organisation_id, user_id, alert_id):
                raise NotFoundError()
            await repo.delete(alert_id)

    async def narratives_matching(self, text: str, limit: int) -> list[NarrativeOption]:
        if len(text.strip()) < 2:
            return []
        async with self.repo() as repo:
            found = [NarrativeOption(**row) for row in await repo.narratives_matching(text.strip(), limit)]
        # Room for both kinds: up to half each, and what one doesn't use goes to the other
        by_title = [n for n in found if n.matched_in == "title"]
        by_claims = [n for n in found if n.matched_in == "claims"]
        titles = min(len(by_title), max(limit // 2, limit - len(by_claims)))
        return by_title[:titles] + by_claims[: limit - titles]

    # The ready-made alert "Narratives arriving in [language]" ----------------------

    async def get_arrival(self, organisation_id: UUID, user_id: UUID) -> ArrivalAlert:
        async with self.repo() as repo:
            return _arrival_alert(await repo.arrival_setting(organisation_id, user_id))

    async def save_arrival(self, organisation_id: UUID, user_id: UUID, data: ArrivalAlertInput) -> ArrivalAlert:
        async with self.repo() as repo:
            setting = await repo.arrival_setting(organisation_id, user_id)
            current = _arrival_alert(setting)
            language = data.language or setting["organisation_language"]
            # No backlog: switching it on, or another language, starts checking from now
            restart = (data.enabled and not current.enabled) or language != current.language
            await repo.save_arrival_setting(organisation_id, user_id, data.enabled, data.language, restart)
            return _arrival_alert(await repo.arrival_setting(organisation_id, user_id))

    async def _arrivals(
        self,
        repo: AlertRepository,
        organisation_id: UUID,
        user_id: UUID,
        setting: DictRow,
        cutoff: datetime,
        cache: ArrivalCache,
    ) -> tuple[ArrivalSection, list[dict[str, Any]]]:
        """What the ready-made alert reports now, and the report rows to record once
        it has been sent."""
        language = setting["language"] or setting["organisation_language"]
        section = ArrivalSection(language=language)
        since = setting["checked_until"]
        if since is None or since >= cutoff:
            return section, []
        key = (language, since)
        if key not in cache:
            found = await repo.arrivals(language, since, cutoff)
            ids = [row["narrative_id"] for row in found]
            cache[key] = (found, await repo.arrival_acceleration(ids) if ids else {})
        found, acceleration = cache[key]
        reported = await repo.arrivals_reported(
            organisation_id, user_id, language, [row["narrative_id"] for row in found]
        ) if found else set()
        rows = []
        for row in found:
            if row["narrative_id"] in reported:
                continue
            section.narratives.append(
                ArrivalNarrative(
                    id=row["narrative_id"],
                    title=row["narrative_title"],
                    link=f"/narratives/{row['narrative_id']}",
                    created_at=row["narrative_created_at"],
                    acceleration=acceleration.get(row["narrative_id"]),
                )
            )
            rows.append({"narrative_id": row["narrative_id"], "video_id": row["video_id"], "claim_id": row["claim_id"]})
        section.narratives.sort(key=lambda n: _fastest_first(n.acceleration))
        return section, rows

    async def arrival_preview(self, organisation_id: UUID, user_id: UUID) -> ArrivalSection:
        """What the ready-made alert would report in the next e-mail, recording nothing."""
        async with self.repo() as repo:
            setting = await repo.arrival_setting(organisation_id, user_id)
            if not setting["enabled"]:
                return ArrivalSection(language=setting["language"] or setting["organisation_language"])
            section, _ = await self._arrivals(
                repo, organisation_id, user_id, setting, await repo.arrival_cutoff(), {}
            )
            return section

    # The daily e-mail -----------------------------------------------------------

    async def _evaluate(
        self, repo: AlertRepository, alert: AlertRule
    ) -> tuple[DigestEntry, list[dict]]:
        """What one alert reports now, sorted into the e-mail's sections, and the
        report rows to record once it has been sent. Each element appears once, with
        every condition it met; a claim of a followed narrative is listed under that
        narrative only."""
        since = await repo.counting_since(alert.id)
        narratives: dict[UUID, DigestItem] = {}
        claims: dict[UUID, DigestItem] = {}
        in_narrative: dict[UUID, dict[UUID, DigestItem]] = {}

        def add(found: dict[UUID, DigestItem], element_id: UUID, title: str, link: str | None, position: int) -> None:
            if element_id in found:
                found[element_id].conditions.append(position)
            else:
                found[element_id] = DigestItem(id=element_id, title=title, conditions=[position], link=link)

        for position, condition in enumerate(alert.conditions, start=1):
            for element_id, title, link in await repo.matches(alert.id, condition, since):
                if condition.type == "new_narrative":
                    add(narratives, element_id, title, link, position)
                elif condition.type == "new_claim_in_narrative" and condition.narrative_id:
                    add(in_narrative.setdefault(condition.narrative_id, {}), element_id, title, link, position)
                else:
                    add(claims, element_id, title, link, position)

        for group in in_narrative.values():
            for item in group.values():
                other = claims.pop(item.id, None)
                if other:
                    item.conditions = sorted(set(item.conditions) | set(other.conditions))

        titles = await repo.narrative_titles(list(in_narrative)) if in_narrative else {}
        entry = DigestEntry(
            alert_id=alert.id,
            alert_name=alert.name,
            narratives=_section(narratives),
            in_narratives=[
                DigestNarrativeGroup(narrative_id=nid, narrative_title=titles.get(nid, ""), **_section(group).model_dump())
                for nid, group in in_narrative.items()
            ],
            claims=_section(claims),
        )
        # Connected narratives only under a new narrative that met a condition with a
        # language filter
        with_language = {
            position
            for position, condition in enumerate(alert.conditions, start=1)
            if condition.type == "new_narrative" and condition.filters.get("language")
        }
        for item in entry.narratives.items:
            if with_language.intersection(item.conditions):
                item.shared_with = await repo.shared_narratives(item.id, CONNECTED_NARRATIVES_LIMIT)
        rows = [
            {"kind": "narrative", "id": i.id, "conditions": i.conditions, "section": "narratives", "in_narrative_id": None}
            for i in narratives.values()
        ]
        rows += [
            {"kind": "claim", "id": i.id, "conditions": i.conditions, "section": "in_narrative", "in_narrative_id": nid}
            for nid, group in in_narrative.items()
            for i in group.values()
        ]
        rows += [
            {"kind": "claim", "id": i.id, "conditions": i.conditions, "section": "claims", "in_narrative_id": None}
            for i in claims.values()
        ]
        return entry, rows

    async def digest_preview(self, organisation_id: UUID, user_id: UUID) -> list[DigestEntry]:
        """What the next e-mail would contain for this person, recording nothing."""
        async with self.repo() as repo:
            entries = []
            for alert in await repo.list_own(organisation_id, user_id):
                if alert.enabled:
                    entry, _ = await self._evaluate(repo, alert)
                    if entry.total:
                        entries.append(entry)
            return entries

    async def _arrivals_for(
        self, person: DictRow, cutoff: datetime, cache: ArrivalCache
    ) -> tuple[ArrivalSection | None, list[dict[str, Any]]]:
        """The ready-made alert's section for one person, or (None, []) when it is off or
        fails: its failure never stops the rest of the e-mail, and what it missed goes
        out next time."""
        try:
            async with self.repo() as repo:
                setting = await repo.arrival_setting(person["organisation_id"], person["user_id"])
                if not setting["enabled"]:
                    return None, []
                section, rows = await self._arrivals(
                    repo, person["organisation_id"], person["user_id"], setting, cutoff, cache
                )
            if rows:
                arrival_subject(section)
                arrival_section_html(section)
            return section, rows
        except Exception:
            log.exception("Failed to find the narratives arriving for user %s", person["user_id"])
            return None, []

    async def send_digests(self) -> tuple[int, int]:
        """One e-mail per person: the ready-made alert's narratives at the top, then
        their triggered alerts, newest first. Reports are recorded in the same
        transaction as the e-mail is sent: if sending fails, nothing is recorded and
        the matches go out next time. If the ready-made alert fails, the e-mail goes
        without it. Returns (e-mails sent, alerts triggered)."""
        async with self.repo() as repo:
            people = await repo.recipients_with_alerts()
            cutoff = await repo.arrival_cutoff()
        emailer = await get_emailer()
        cache: ArrivalCache = {}
        sent = triggered = 0
        for person in people:
            try:
                arrivals, arrival_rows = await self._arrivals_for(person, cutoff, cache)
                async with self.repo() as repo:
                    alerts = [
                        a
                        for a in await repo.list_own(person["organisation_id"], person["user_id"])
                        if a.enabled
                    ]
                    entries, reports = [], []
                    for alert in alerts:
                        entry, rows = await self._evaluate(repo, alert)
                        if entry.total:
                            entries.append(entry)
                            reports.append((alert.id, rows))
                    if arrivals is not None:
                        try:
                            async with repo.savepoint("arrivals"):
                                # Checked even when there's nothing to send
                                await repo.record_arrivals(
                                    person["organisation_id"], person["user_id"], arrivals.language, arrival_rows, cutoff
                                )
                        except Exception:
                            log.exception("Failed to record the narratives arriving for user %s", person["user_id"])
                            arrivals, arrival_rows = None, []
                    if not entries and not arrival_rows:
                        continue
                    for alert_id, rows in reports:
                        await repo.record_reports(alert_id, rows)
                    names = await repo.names([c for a in alerts for c in a.conditions])
                    summaries = {a.id: [condition_summary(c, names) for c in a.conditions] for a in alerts}
                    subject, html = alert_digest_message(entries, summaries, arrivals if arrival_rows else None)
                    emailer.send(person["email"], subject, html)
                sent += 1
                triggered += len(entries) + (1 if arrival_rows else 0)
            except Exception:
                # One person's failure doesn't stop the others; their matches stay
                # unrecorded and go out next time.
                log.exception("Failed to send the alert e-mail to user %s", person["user_id"])
        return sent, triggered
