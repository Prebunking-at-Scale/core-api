from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, AsyncIterator
from uuid import UUID

import psycopg
from psycopg.rows import DictRow
from psycopg.types.json import Jsonb

from core.alerts.models import (
    AlertCondition,
    AlertConditionInput,
    AlertRule,
    SharedNarrative,
)
from core.alerts.summary import names_for
from core.search.models import SearchFilters
from core.search.query import QUERIES

# How far back an element may have appeared and still be reported: an element can
# match a few days after it appears (a claim gets its topic or its narrative later).
CANDIDATE_WINDOW_DAYS = 7
# Matches counted per condition and run, at most
MATCH_CAP = 10_000


def search_filters(filters: dict[str, Any]) -> SearchFilters:
    """A condition's filters as the search's, so alerts match exactly like Research."""
    return SearchFilters(
        topic_ids=filters.get("topic_id", []),
        entity_ids=filters.get("entity_id", []),
        keywords=filters.get("keyword", []),
        keyword_mode=filters.get("keyword_mode", "any"),
        languages=filters.get("language", []),
        platforms=filters.get("platform", []),
        channels=filters.get("channel", []),
        spread_patterns=filters.get("spread_pattern", []),
    )


def _link(element_id: UUID, video_id: UUID | None, start_time_s: float | None) -> str | None:
    """Where an element opens in PAS: a narrative's page, or a claim's video at the
    moment it is said (claims have no page of their own), as the claim cards do."""
    if start_time_s is None:
        return f"/narratives/{element_id}"
    if video_id is None:
        return None
    return f"/videos/{video_id}?t={int(start_time_s)}"


class AlertRepository:
    """Alerts belong to one person in one organisation: every read and write for the
    API is scoped to both."""

    def __init__(self, session: psycopg.AsyncCursor[DictRow]) -> None:
        self._session = session

    # Reading ---------------------------------------------------------------------

    async def _with_conditions(self, rows: list[DictRow]) -> list[AlertRule]:
        if not rows:
            return []
        ids = [row["id"] for row in rows]
        await self._session.execute(
            """
            SELECT id, alert_id, type, narrative_id, filters
            FROM alert_rule_conditions
            WHERE alert_id = ANY(%(ids)s)
            ORDER BY alert_id, position
            """,
            {"ids": ids},
        )
        conditions: dict[UUID, list[AlertCondition]] = {}
        for row in await self._session.fetchall():
            conditions.setdefault(row["alert_id"], []).append(
                AlertCondition(id=row["id"], type=row["type"], narrative_id=row["narrative_id"], filters=row["filters"])
            )
        return [AlertRule(**row, conditions=conditions.get(row["id"], [])) for row in rows]

    _SELECT = """
        SELECT a.id, a.name, a.enabled, a.created_at,
               (SELECT max(r.reported_at) FROM alert_rule_reports r WHERE r.alert_id = a.id) AS last_match_at
        FROM alert_rules a
    """

    async def list_own(self, organisation_id: UUID, user_id: UUID) -> list[AlertRule]:
        await self._session.execute(
            self._SELECT
            + " WHERE a.organisation_id = %(organisation_id)s AND a.user_id = %(user_id)s"
            + " ORDER BY a.created_at DESC, a.id",
            {"organisation_id": organisation_id, "user_id": user_id},
        )
        return await self._with_conditions(await self._session.fetchall())

    async def get_own(self, organisation_id: UUID, user_id: UUID, alert_id: UUID) -> AlertRule | None:
        await self._session.execute(
            self._SELECT
            + " WHERE a.id = %(id)s AND a.organisation_id = %(organisation_id)s AND a.user_id = %(user_id)s",
            {"id": alert_id, "organisation_id": organisation_id, "user_id": user_id},
        )
        found = await self._with_conditions(await self._session.fetchall())
        return found[0] if found else None

    # Writing ---------------------------------------------------------------------

    async def _write_conditions(self, alert_id: UUID, conditions: list[AlertConditionInput]) -> None:
        await self._session.execute("DELETE FROM alert_rule_conditions WHERE alert_id = %(id)s", {"id": alert_id})
        await self._session.executemany(
            """
            INSERT INTO alert_rule_conditions (alert_id, position, type, narrative_id, filters)
            VALUES (%(alert_id)s, %(position)s, %(type)s, %(narrative_id)s, %(filters)s)
            """,
            [
                {
                    "alert_id": alert_id,
                    "position": position,
                    "type": c.type,
                    "narrative_id": c.narrative_id,
                    "filters": Jsonb(c.filters),
                }
                for position, c in enumerate(conditions, start=1)
            ],
        )

    async def create(
        self,
        organisation_id: UUID,
        user_id: UUID,
        name: str,
        enabled: bool,
        conditions: list[AlertConditionInput],
    ) -> UUID:
        await self._session.execute(
            """
            INSERT INTO alert_rules (organisation_id, user_id, name, enabled)
            VALUES (%(organisation_id)s, %(user_id)s, %(name)s, %(enabled)s)
            RETURNING id
            """,
            {"organisation_id": organisation_id, "user_id": user_id, "name": name, "enabled": enabled},
        )
        row = await self._session.fetchone()
        assert row
        await self._write_conditions(row["id"], conditions)
        return row["id"]

    async def replace(
        self,
        alert_id: UUID,
        name: str,
        enabled: bool,
        conditions: list[AlertConditionInput],
        restart_counting: bool,
    ) -> None:
        await self._session.execute(
            """
            UPDATE alert_rules
            SET name = %(name)s, enabled = %(enabled)s, updated_at = CURRENT_TIMESTAMP,
                counting_since = CASE WHEN %(restart)s THEN CURRENT_TIMESTAMP ELSE counting_since END
            WHERE id = %(id)s
            """,
            {"id": alert_id, "name": name, "enabled": enabled, "restart": restart_counting},
        )
        await self._write_conditions(alert_id, conditions)

    async def delete(self, alert_id: UUID) -> None:
        await self._session.execute("DELETE FROM alert_rules WHERE id = %(id)s", {"id": alert_id})

    async def follow_merged_narrative(self, source_id: UUID, target_id: UUID) -> None:
        """Conditions that followed a narrative merged into another follow the target."""
        await self._session.execute(
            "UPDATE alert_rule_conditions SET narrative_id = %(target)s WHERE narrative_id = %(source)s",
            {"source": source_id, "target": target_id},
        )

    async def narratives_matching(self, text: str, limit: int) -> list[dict[str, Any]]:
        """Narratives with the text in their title, then those with it only in one of
        their claims, each newest first and up to `limit` each, ignoring case, accents and hyphens (the search's
        normalize_text and its trigram indexes)."""
        params = {
            "pattern": text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_"),
            "limit": limit,
        }
        await self._session.execute(
            """
            WITH by_title AS (
                SELECT id, title, created_at, 'title' AS matched_in FROM narratives
                WHERE normalize_text(title) LIKE ('%%' || normalize_text(%(pattern)s) || '%%')
                ORDER BY created_at DESC, id DESC
                LIMIT %(limit)s
            ),
            by_claims AS (
                SELECT n.id, n.title, n.created_at, 'claims' AS matched_in FROM narratives n
                WHERE n.id IN (
                    SELECT cn.narrative_id FROM claim_narratives cn
                    JOIN video_claims c ON c.id = cn.claim_id
                    WHERE normalize_text(c.claim) LIKE ('%%' || normalize_text(%(pattern)s) || '%%')
                )
                AND n.id NOT IN (SELECT id FROM by_title)
                AND normalize_text(n.title) NOT LIKE ('%%' || normalize_text(%(pattern)s) || '%%')
                ORDER BY n.created_at DESC, n.id DESC
                LIMIT %(limit)s
            )
            SELECT id, title, matched_in FROM (
                SELECT *, 0 AS grp FROM by_title UNION ALL SELECT *, 1 FROM by_claims
            ) found
            ORDER BY grp, created_at DESC, id DESC
            """,
            params,
        )
        return await self._session.fetchall()

    async def names(self, conditions: list[AlertCondition]) -> dict[str, str]:
        return await names_for(self._session, conditions)

    async def narrative_titles(self, ids: list[UUID]) -> dict[UUID, str]:
        await self._session.execute("SELECT id, title FROM narratives WHERE id = ANY(%(ids)s)", {"ids": ids})
        return {row["id"]: row["title"] for row in await self._session.fetchall()}

    async def shared_narratives(self, narrative_id: UUID, limit: int) -> list[SharedNarrative]:
        """The narratives shared together with this one: those with a claim in any of
        its videos, by how many videos they share with it."""
        await self._session.execute(
            """
            WITH its_videos AS (
                SELECT DISTINCT vc.video_id
                FROM video_claims vc
                JOIN claim_narratives cn ON cn.claim_id = vc.id
                WHERE cn.narrative_id = %(narrative_id)s
            )
            SELECT n.id, n.title, COUNT(DISTINCT vc.video_id) AS shared_videos
            FROM its_videos iv
            JOIN video_claims vc ON vc.video_id = iv.video_id
            JOIN claim_narratives cn ON cn.claim_id = vc.id
            JOIN narratives n ON n.id = cn.narrative_id
            WHERE cn.narrative_id <> %(narrative_id)s
            GROUP BY n.id, n.title
            ORDER BY shared_videos DESC, n.title
            LIMIT %(limit)s
            """,
            {"narrative_id": narrative_id, "limit": limit},
        )
        return [SharedNarrative(**row) for row in await self._session.fetchall()]

    # Matching --------------------------------------------------------------------

    async def matches(
        self, alert_id: UUID, condition: AlertCondition, counting_since: datetime
    ) -> list[tuple[UUID, str, str | None]]:
        """(id, title, link) of what one condition matches now and its alert hasn't reported:
        elements that appeared after the alert's starting point (and in the last
        CANDIDATE_WINDOW_DAYS), with the search's own matching. Newest first."""
        filters = search_filters(condition.filters)
        params: dict[str, Any] = {
            "_alert": alert_id,
            "_since": counting_since,
            "_window": f"{CANDIDATE_WINDOW_DAYS} days",
            "_cap": MATCH_CAP,
        }
        if condition.type == "new_narrative":
            query = QUERIES["narratives"](filters)
            sql = f"""
                SELECT n.id, n.title, NULL::uuid AS video_id, NULL::float AS start_time_s,
                       n.created_at AS appeared FROM narratives n
                WHERE {query.where_sql}
                  AND n.created_at >= %(_since)s
                  AND n.created_at >= CURRENT_TIMESTAMP - %(_window)s::interval
                  AND NOT EXISTS (SELECT 1 FROM alert_rule_reports r WHERE r.alert_id = %(_alert)s
                                  AND r.element_kind = 'narrative' AND r.element_id = n.id)
                ORDER BY n.created_at DESC LIMIT %(_cap)s
            """
        else:
            query = QUERIES["claims"](filters)
            if condition.type == "new_claim":
                appeared = "c.created_at"
                joined = ""
            else:
                # Joining the followed narrative is what counts, even for an older claim
                appeared = "fn.created_at"
                joined = "JOIN claim_narratives fn ON fn.claim_id = c.id AND fn.narrative_id = %(_narrative)s"
                params["_narrative"] = condition.narrative_id
            sql = f"""
                SELECT c.id, c.claim AS title, c.video_id, c.start_time_s,
                       {appeared} AS appeared FROM {query.from_sql} {joined}
                WHERE {query.where_sql}
                  AND {appeared} >= %(_since)s
                  AND {appeared} >= CURRENT_TIMESTAMP - %(_window)s::interval
                  AND NOT EXISTS (SELECT 1 FROM alert_rule_reports r WHERE r.alert_id = %(_alert)s
                                  AND r.element_kind = 'claim' AND r.element_id = c.id)
                ORDER BY {appeared} DESC LIMIT %(_cap)s
            """
        await self._session.execute(sql, {**query.params, **params})
        return [
            (row["id"], row["title"], _link(row["id"], row["video_id"], row["start_time_s"]))
            for row in await self._session.fetchall()
        ]

    async def record_reports(self, alert_id: UUID, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        await self._session.executemany(
            """
            INSERT INTO alert_rule_reports (alert_id, element_kind, element_id, conditions, section, in_narrative_id)
            VALUES (%(alert_id)s, %(kind)s, %(id)s, %(conditions)s, %(section)s, %(in_narrative_id)s)
            ON CONFLICT DO NOTHING
            """,
            [{"alert_id": alert_id, **row} for row in rows],
        )

    # The daily run ---------------------------------------------------------------

    async def recipients_with_alerts(self) -> list[DictRow]:
        """Each person with an enabled alert, their own or the ready-made one, while they
        and their organisation are active: (user_id, organisation_id, email)."""
        await self._session.execute(
            """
            SELECT DISTINCT a.user_id, a.organisation_id, u.email
            FROM (
                SELECT user_id, organisation_id FROM alert_rules WHERE enabled
                UNION
                SELECT user_id, organisation_id FROM arrival_alerts WHERE enabled
            ) a
            JOIN users u ON u.id = a.user_id
            JOIN organisations o ON o.id = a.organisation_id AND o.deactivated IS NULL
            JOIN organisation_users ou ON ou.user_id = a.user_id AND ou.organisation_id = a.organisation_id
                 AND ou.deactivated IS NULL
            """
        )
        return await self._session.fetchall()

    # The ready-made alert "Narratives arriving in [language]" ----------------------

    async def arrival_setting(self, organisation_id: UUID, user_id: UUID) -> DictRow:
        """The person's setting, with defaults when they never changed it: enabled,
        language (theirs or NULL), organisation_language, checked_until, last_match_at."""
        await self._session.execute(
            """
            SELECT coalesce(a.enabled, false) AS enabled, a.language, o.language AS organisation_language,
                   a.checked_until,
                   (SELECT max(r.reported_at) FROM arrival_alert_reports r
                    WHERE r.user_id = %(user_id)s AND r.organisation_id = %(organisation_id)s) AS last_match_at
            FROM organisations o
            LEFT JOIN arrival_alerts a ON a.organisation_id = o.id AND a.user_id = %(user_id)s
            WHERE o.id = %(organisation_id)s
            """,
            {"organisation_id": organisation_id, "user_id": user_id},
        )
        row = await self._session.fetchone()
        assert row
        return row

    async def save_arrival_setting(
        self, organisation_id: UUID, user_id: UUID, enabled: bool, language: str | None, restart: bool
    ) -> None:
        await self._session.execute(
            """
            INSERT INTO arrival_alerts (user_id, organisation_id, enabled, language)
            VALUES (%(user_id)s, %(organisation_id)s, %(enabled)s, %(language)s)
            ON CONFLICT (user_id, organisation_id) DO UPDATE
            SET enabled = EXCLUDED.enabled, language = EXCLUDED.language, updated_at = CURRENT_TIMESTAMP,
                checked_until = CASE WHEN %(restart)s THEN CURRENT_TIMESTAMP ELSE arrival_alerts.checked_until END
            """,
            {
                "organisation_id": organisation_id,
                "user_id": user_id,
                "enabled": enabled,
                "language": language,
                "restart": restart,
            },
        )

    async def arrival_cutoff(self) -> datetime:
        """A run covers claims ingested until an hour ago, so the pipeline has had time
        to link them to their narratives."""
        await self._session.execute("SELECT (CURRENT_TIMESTAMP - interval '1 hour')::timestamp AS cutoff")
        row = await self._session.fetchone()
        assert row
        return row["cutoff"]

    async def arrivals(self, language: str, since: datetime, cutoff: datetime) -> list[DictRow]:
        """Narratives created before `since`, with no claims in the language ingested
        before it and at least one ingested between `since` and `cutoff`, and early
        surge now. One row per narrative, with the first of those claims and its video
        (recorded with the report)."""
        await self._session.execute(
            """
            WITH new_claims AS (
                SELECT c.id, c.video_id, c.start_time_s, c.created_at, cn.narrative_id
                FROM video_claims c
                JOIN claim_narratives cn ON cn.claim_id = c.id
                WHERE c.metadata->>'language' = %(language)s
                  AND c.created_at >= %(since)s AND c.created_at < %(cutoff)s
            )
            SELECT DISTINCT ON (n.id)
                   n.id AS narrative_id, n.title AS narrative_title, n.created_at AS narrative_created_at,
                   nc.id AS claim_id, nc.video_id
            FROM new_claims nc
            JOIN narratives n ON n.id = nc.narrative_id
            WHERE n.created_at < %(since)s
              AND n.spread_pattern = 'early_surge'
              AND NOT EXISTS (
                  SELECT 1 FROM claim_narratives cn2
                  JOIN video_claims c2 ON c2.id = cn2.claim_id
                  WHERE cn2.narrative_id = n.id
                    AND c2.metadata->>'language' = %(language)s
                    AND c2.created_at < %(since)s
              )
            ORDER BY n.id, nc.created_at, nc.start_time_s
            """,
            {"language": language, "since": since, "cutoff": cutoff},
        )
        return await self._session.fetchall()

    async def arrival_acceleration(self, narrative_ids: list[UUID]) -> dict[UUID, float]:
        """The percentile of each narrative's latest acceleration."""
        await self._session.execute(
            """
            SELECT DISTINCT ON (narrative_id) narrative_id, (metadata->>'percentile')::float AS percentile
            FROM narrative_analysis_indicators
            WHERE narrative_id = ANY(%(ids)s) AND indicator_type = 'acceleration_rate'
            ORDER BY narrative_id, calculated_at DESC
            """,
            {"ids": narrative_ids},
        )
        return {
            row["narrative_id"]: row["percentile"]
            for row in await self._session.fetchall()
            if row["percentile"] is not None
        }

    async def arrivals_reported(
        self, organisation_id: UUID, user_id: UUID, language: str, narrative_ids: list[UUID]
    ) -> set[UUID]:
        await self._session.execute(
            """
            SELECT narrative_id FROM arrival_alert_reports
            WHERE user_id = %(user_id)s AND organisation_id = %(organisation_id)s
              AND language = %(language)s AND narrative_id = ANY(%(ids)s)
            """,
            {"organisation_id": organisation_id, "user_id": user_id, "language": language, "ids": narrative_ids},
        )
        return {row["narrative_id"] for row in await self._session.fetchall()}

    @asynccontextmanager
    async def savepoint(self, name: str) -> AsyncIterator[None]:
        """Undo only what's written inside it if it fails, keeping the rest of the transaction."""
        await self._session.execute(f"SAVEPOINT {name}")
        try:
            yield
        except Exception:
            await self._session.execute(f"ROLLBACK TO SAVEPOINT {name}")
            raise
        await self._session.execute(f"RELEASE SAVEPOINT {name}")

    async def record_arrivals(
        self, organisation_id: UUID, user_id: UUID, language: str, rows: list[dict[str, Any]], cutoff: datetime
    ) -> None:
        """What was e-mailed, and how far the alert has checked."""
        if rows:
            await self._session.executemany(
                """
                INSERT INTO arrival_alert_reports (user_id, organisation_id, language, narrative_id, video_id, claim_id)
                VALUES (%(user_id)s, %(organisation_id)s, %(language)s, %(narrative_id)s, %(video_id)s, %(claim_id)s)
                ON CONFLICT DO NOTHING
                """,
                [{"organisation_id": organisation_id, "user_id": user_id, "language": language, **row} for row in rows],
            )
        await self._session.execute(
            """
            UPDATE arrival_alerts SET checked_until = greatest(checked_until, %(cutoff)s)
            WHERE user_id = %(user_id)s AND organisation_id = %(organisation_id)s
            """,
            {"organisation_id": organisation_id, "user_id": user_id, "cutoff": cutoff},
        )

    async def counting_since(self, alert_id: UUID) -> datetime:
        await self._session.execute("SELECT counting_since FROM alert_rules WHERE id = %(id)s", {"id": alert_id})
        row = await self._session.fetchone()
        assert row
        return row["counting_since"]
