from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg
from psycopg import sql
from psycopg.rows import DictRow
from psycopg.types.json import Jsonb

from core.analysis import embedding
from core.errors import ConflictError
from core.languages.models import LanguageWithVideoCount
from core.models import Narrative, Video, VideoStats
from core.videos.models import VideoFilters


class VideoRepository:
    def __init__(self, session: psycopg.AsyncCursor[DictRow]) -> None:
        self._session = session

    async def get_video_by_id(self, video_id: UUID) -> Video | None:
        await self._session.execute(
            """
            SELECT * FROM videos WHERE id = %(video_id)s
            """,
            {"video_id": video_id},
        )
        row = await self._session.fetchone()
        if not row:
            return None
        return Video(**row)

    async def add_video(self, video: Video) -> Video:
        encoded = embedding.encode(video.title + " " + video.description)
        try:
            await self._session.execute(
                """
                INSERT INTO videos (
                    id,
                    title,
                    description,
                    platform,
                    source_url,
                    destination_path,
                    uploaded_at,
                    views,
                    likes,
                    comments,
                    channel,
                    channel_followers,
                    scrape_topic,
                    scrape_keyword,
                    metadata,
                    embedding
                )
                VALUES (
                    %(id)s,
                    %(title)s,
                    %(description)s,
                    %(platform)s,
                    %(source_url)s,
                    %(destination_path)s,
                    %(uploaded_at)s,
                    %(views)s,
                    %(likes)s,
                    %(comments)s,
                    %(channel)s,
                    %(channel_followers)s,
                    %(scrape_topic)s,
                    %(scrape_keyword)s,
                    %(metadata)s,
                    %(embedding)s
                )
                RETURNING *
                """,
                {
                    **video.model_dump(),
                    "metadata": Jsonb(video.metadata),
                    "embedding": list(encoded),
                },
            )
        except psycopg.errors.UniqueViolation:
            raise ConflictError("video ids must be unique")
        row = await self._session.fetchone()
        if not row:
            raise ValueError("Failed to insert video")

        await self._session.execute(
            """
            INSERT INTO video_stats (video_id, views, likes, comments, channel_followers)
            VALUES (%(video_id)s, %(views)s, %(likes)s, %(comments)s, %(channel_followers)s)
            """,
            {
                "video_id": video.id,
                "views": video.views,
                "likes": video.likes,
                "comments": video.comments,
                "channel_followers": video.channel_followers,
            },
        )

        return Video(**row)

    async def update_video(self, video: Video) -> Video:
        await self._session.execute(
            """
            SELECT views, likes, comments, channel_followers
            FROM videos WHERE id = %(id)s
            """,
            {"id": video.id},
        )
        old_row = await self._session.fetchone()
        if not old_row:
            raise ValueError(f"Video with ID {video.id} not found")

        await self._session.execute(
            """
            UPDATE videos
            SET
                title = %(title)s,
                description = %(description)s,
                views = %(views)s,
                likes = %(likes)s,
                comments = %(comments)s,
                channel_followers = %(channel_followers)s,
                metadata = metadata || %(metadata)s,
                updated_at = NOW()
            WHERE id = %(id)s
            RETURNING *
            """,
            video.model_dump() | {"metadata": Jsonb(video.metadata)},
        )
        row = await self._session.fetchone()
        if not row:
            raise ValueError(f"Video with ID {video.id} not found")

        stats_changed = (
            old_row["views"] != video.views
            or old_row["likes"] != video.likes
            or old_row["comments"] != video.comments
            or old_row["channel_followers"] != video.channel_followers
        )
        if stats_changed:
            await self._session.execute(
                """
                INSERT INTO video_stats (video_id, views, likes, comments, channel_followers)
                VALUES (%(video_id)s, %(views)s, %(likes)s, %(comments)s, %(channel_followers)s)
                """,
                {
                    "video_id": video.id,
                    "views": video.views,
                    "likes": video.likes,
                    "comments": video.comments,
                    "channel_followers": video.channel_followers,
                },
            )

        return Video(**row)

    async def delete_video(self, video_id: UUID) -> None:
        await self._session.execute(
            """
            DELETE FROM videos WHERE id = %(video_id)s
            """,
            {"video_id": video_id},
        )
        if self._session.rowcount == 0:
            raise ValueError(f"Video with ID {video_id} not found")

    async def filter_videos(self, filters: VideoFilters) -> list[Video]:
        wheres = [sql.SQL("1=1")]
        additional_params = {}
        if filters.platform:
            wheres.append(sql.SQL("v.platform = ANY(%(platform)s)"))

        if filters.channel:
            wheres.append(sql.SQL("v.channel = ANY(%(channel)s)"))

        if filters.metadata:
            wheres.append(sql.SQL("v.metadata @@ %(metadata)s"))

        if filters.semantic:
            additional_params["encoded"] = list(embedding.encode(filters.semantic))
            wheres.append(sql.SQL("v.embedding <=> %(encoded)s::vector < 0.75"))

        if filters.cursor:
            wheres.append(
                sql.SQL("""
                v.created_at < (
                        SELECT created_at FROM videos WHERE id = %(cursor)s
                )
                """)
            )

        full_query = sql.SQL("""
            SELECT
                v.id,
                v.title,
                v.description,
                v.platform,
                v.source_url,
                v.destination_path,
                v.uploaded_at,
                v.views,
                v.likes,
                v.comments,
                v.channel,
                v.channel_followers,
                v.scrape_topic,
                v.scrape_keyword,
                v.metadata,
                v.updated_at,
                v.created_at
            FROM videos v
            WHERE {wheres}
            ORDER BY v.created_at DESC
            LIMIT %(limit)s
            """).format(wheres=sql.Composed(wheres).join(" AND "))

        await self._session.execute(
            full_query, params=filters.model_dump() | additional_params
        )
        return [Video(**row) for row in await self._session.fetchall()]

    async def get_videos_paginated(
        self,
        limit: int,
        offset: int,
        platform: str | None = None,
        channel: str | None = None,
        text: str | None = None,
        language: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> tuple[list[Video], int]:
        wheres = [sql.SQL("1=1")]
        params: dict[str, Any] = {"limit": limit, "offset": offset}

        if platform:
            wheres.append(sql.SQL("LOWER(platform) LIKE LOWER(%(platform)s)"))
            params["platform"] = f"%{platform}%"

        if channel:
            wheres.append(sql.SQL("LOWER(channel) LIKE LOWER(%(channel)s)"))
            params["channel"] = f"%{channel}%"

        if text:
            wheres.append(
                sql.SQL(
                    "(LOWER(title) LIKE LOWER(%(text)s) OR LOWER(description) LIKE LOWER(%(text)s))"
                )
            )
            params["text"] = f"%{text}%"

        if language:
            wheres.append(sql.SQL("metadata->>'language' = %(language)s"))
            params["language"] = language

        # uploaded_at is when the video was posted on the platform, not when we
        # ingested it; ingestion says nothing about when the content circulated.
        if start_date:
            wheres.append(sql.SQL("uploaded_at >= %(start_date)s"))
            params["start_date"] = start_date

        if end_date:
            wheres.append(sql.SQL("uploaded_at <= %(end_date)s"))
            params["end_date"] = end_date

        where_clause = sql.Composed(wheres).join(" AND ")

        # Get total count
        count_query = sql.SQL("""
            SELECT COUNT(*) FROM videos
            WHERE {wheres}
        """).format(wheres=where_clause)

        await self._session.execute(count_query, params)
        total = (await self._session.fetchone())["count"]  # type: ignore

        # Get paginated results
        data_query = sql.SQL("""
            SELECT * FROM videos
            WHERE {wheres}
            ORDER BY created_at DESC
            LIMIT %(limit)s OFFSET %(offset)s
        """).format(wheres=where_clause)

        await self._session.execute(data_query, params)
        videos = [Video(**row) for row in await self._session.fetchall()]

        return videos, total

    async def get_narratives_for_video(self, video_id: UUID) -> list[Narrative]:
        """Get all narratives associated with a video through its claims"""
        await self._session.execute(
            """
            SELECT * FROM narratives n
			WHERE EXISTS (
				SELECT 1 FROM claim_narratives cn
				JOIN video_claims c ON cn.claim_id = c.id
				WHERE c.video_id = %(video_id)s AND cn.narrative_id = n.id
			)
			ORDER BY n.created_at DESC
            """,
            {"video_id": video_id},
        )
        return [Narrative(**row) for row in await self._session.fetchall()]

    async def get_languages_associated_with_videos(
        self,
    ) -> list[LanguageWithVideoCount]:
        await self._session.execute(
            """
            SELECT metadata->>'language' as language, count(*)
            FROM videos
            WHERE metadata ? 'language'
            GROUP BY metadata->>'language'
            ORDER BY count(*) DESC
            """,
        )
        rows = await self._session.fetchall()
        return [LanguageWithVideoCount(**row) for row in rows]

    async def get_video_stats_history(self, video_id: UUID) -> list[VideoStats]:
        """Get all historical stats records for a video, ordered by recorded_at descending"""
        await self._session.execute(
            """
            SELECT video_id, views, likes, comments, channel_followers, recorded_at
            FROM video_stats
            WHERE video_id = %(video_id)s
            ORDER BY recorded_at DESC
            """,
            {"video_id": video_id},
        )
        return [VideoStats(**row) for row in await self._session.fetchall()]

    async def get_videos_by_expected_views(
        self, limit: int, min_age_hours: float, platform: str | None = None
    ) -> list[Video]:
        """Get videos ordered by expected views since we last checked their stats.

        A check that finds no new stats, such as one on a deleted video, only moves
        `updated_at`. Measuring the view rate up to that check brings the rate down each
        time, so a video that never changes drops down the list.
        """
        params: dict[str, Any] = {
            "limit": limit,
            "min_age_seconds": min_age_hours * 3600,
        }

        platform_filter = sql.SQL("")
        if platform:
            platform_filter = sql.SQL("AND LOWER(v.platform) LIKE LOWER(%(platform)s)")
            params["platform"] = f"%{platform}%"

        query = sql.SQL("""
            WITH latest_stats AS (
                SELECT DISTINCT ON (video_id)
                    video_id,
                    recorded_at
                FROM video_stats
                ORDER BY video_id, recorded_at DESC
            ),
            previous_stats AS (
                SELECT DISTINCT ON (vs.video_id)
                    vs.video_id,
                    vs.views as prev_views,
                    vs.recorded_at as prev_recorded_at
                FROM video_stats vs
                INNER JOIN latest_stats ls ON vs.video_id = ls.video_id
                WHERE vs.recorded_at < ls.recorded_at
                ORDER BY vs.video_id, vs.recorded_at DESC
            ),
            view_rates AS (
                SELECT
                    v.id as video_id,
                    CASE
                        WHEN ps.prev_views IS NOT NULL
                             AND EXTRACT(EPOCH FROM (lc.checked_at - ps.prev_recorded_at)) > 0
                        THEN (GREATEST((v.views - ps.prev_views), 0)) / EXTRACT(EPOCH FROM (lc.checked_at - ps.prev_recorded_at))
                        WHEN v.uploaded_at IS NOT NULL
                             AND EXTRACT(EPOCH FROM (lc.checked_at - v.uploaded_at)) > 0
                        THEN v.views / EXTRACT(EPOCH FROM (lc.checked_at - v.uploaded_at))
                        ELSE 0
                    END as views_per_second,
                    EXTRACT(EPOCH FROM (NOW() - lc.checked_at)) as seconds_since_check
                FROM videos v
                INNER JOIN latest_stats ls ON v.id = ls.video_id
                CROSS JOIN LATERAL (
                    SELECT GREATEST(ls.recorded_at, v.updated_at) as checked_at
                ) lc
                LEFT JOIN previous_stats ps ON v.id = ps.video_id
            )
            SELECT
                v.id,
                v.title,
                v.description,
                v.platform,
                v.source_url,
                v.destination_path,
                v.uploaded_at,
                v.channel,
                v.scrape_topic,
                v.scrape_keyword,
                v.metadata,
                v.created_at,
                v.updated_at,
                v.views,
                v.likes,
                v.comments,
                v.channel_followers,
                (vr.views_per_second * vr.seconds_since_check) as expected_views
            FROM videos v
            INNER JOIN view_rates vr ON v.id = vr.video_id
            WHERE vr.seconds_since_check >= %(min_age_seconds)s
            {platform_filter}
            ORDER BY expected_views DESC
            LIMIT %(limit)s
            """).format(platform_filter=platform_filter)

        await self._session.execute(query, params)
        return [Video(**row) for row in await self._session.fetchall()]
