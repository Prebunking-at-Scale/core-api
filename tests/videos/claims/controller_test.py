from typing import Any
from unittest.mock import ANY
from uuid import uuid4

from litestar import Litestar
from litestar.testing import AsyncTestClient
from pytest import MonkeyPatch, mark

from core.models import Video, TranscriptSentence, Claim
from core.videos.claims import repo as claims_repo
from core.videos.claims.models import VideoClaims
from tests.videos.conftest import ClaimsFactory

from core.videos.controller import find_nearest_sentence


async def test_add_claims(
    api_key_client: AsyncTestClient[Litestar], video: Video
) -> None:
    claims = ClaimsFactory.build(video_id=video.id)
    claims_json = claims.model_dump(mode="json")
    response = await api_key_client.post(
        f"/api/videos/{video.id}/claims",
        json=claims_json,
    )

    claims_json["claims"][0] = claims_json["claims"][0] | {
        "created_at": ANY,
        "updated_at": ANY,
        "video_id": str(video.id),
        "entities": [],
    }
    assert response.status_code == 201
    assert response.json() == {"data": claims_json}


async def test_get_empty_claims(
    api_key_client: AsyncTestClient[Litestar], video: Video
) -> None:
    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200
    assert response.json() == {"data": {"claims": [], "video_id": str(video.id)}}


async def test_get_claims(
    api_key_client: AsyncTestClient[Litestar], video: Video, video_claims: VideoClaims
) -> None:
    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200
    claims_json = video_claims.model_dump(mode="json")
    claims_json["claims"][0] = claims_json["claims"][0] | {
        "created_at": ANY,
        "updated_at": ANY,
        "video_id": str(video.id),
        "entities": ANY,
    }
    assert response.json() == {"data": claims_json}


async def test_delete_claims(
    api_key_client: AsyncTestClient[Litestar],
    video: Video,
    video_claims: VideoClaims,  # side effects
) -> None:
    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200
    assert len(response.json()["data"]["claims"]) > 0

    response = await api_key_client.delete(f"/api/videos/{video.id}/claims")
    assert response.status_code == 204

    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200
    assert response.json() == {"data": {"claims": [], "video_id": str(video.id)}}


async def test_delete_video_also_deletes_claims(
    api_key_client: AsyncTestClient[Litestar],
    video: Video,
    video_claims: VideoClaims,  # side effects
) -> None:
    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200

    response = await api_key_client.delete(f"/api/videos/{video.id}")
    assert response.status_code == 204

    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 404


async def test_delete_claim(
    api_key_client: AsyncTestClient[Litestar],
    video: Video,
    video_claims: VideoClaims,  # side effects
) -> None:
    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200

    claims = response.json().get("data").get("claims")
    assert len(claims) == 1
    claim = claims[0]

    response = await api_key_client.delete(
        f"/api/videos/{video.id}/claims/{claim['id']}"
    )
    assert response.status_code == 204

    response = await api_key_client.get(f"/api/videos/{video.id}/claims")
    assert response.status_code == 200
    assert response.json() == {"data": {"claims": [], "video_id": str(video.id)}}


async def test_update_claim_metadata(
    api_key_client: AsyncTestClient[Litestar], video: Video, video_claims: VideoClaims
) -> None:
    claim = video_claims.claims[0]
    updated_metadata = {"new": "test"}
    update_response = await api_key_client.patch(
        f"/api/videos/{video.id}/claims/{claim.id}/metadata",
        json=updated_metadata,
    )
    assert update_response.status_code == 200
    assert update_response.json() == {"data": claim.metadata | updated_metadata}


async def test_find_nearest_sentence():
    claim1 = Claim(video_id=None, claim="", start_time_s=1.5)
    claim2 = Claim(video_id=None, claim="", start_time_s=2.6)
    claim3 = Claim(video_id=None, claim="", start_time_s=0)
    claim4 = Claim(video_id=None, claim="", start_time_s=7)

    sentences = [
        TranscriptSentence(source="", text="", start_time_s=1),
        TranscriptSentence(source="", text="", start_time_s=2),
        TranscriptSentence(source="", text="", start_time_s=3),
        TranscriptSentence(source="", text="", start_time_s=4),
    ]

    assert find_nearest_sentence(claim1, sentences) == sentences[0]
    assert find_nearest_sentence(claim2, sentences) == sentences[2]
    assert find_nearest_sentence(claim3, sentences) == sentences[0]
    assert find_nearest_sentence(claim4, sentences) == sentences[3]


async def add_scored_claims(
    client: AsyncTestClient[Litestar], video: Video, scores: list[float | None]
) -> None:
    claims = [
        Claim(
            id=uuid4(),
            claim=f"claim {i}",
            start_time_s=i,
            metadata={} if score is None else {"score": score},
        )
        for i, score in enumerate(scores)
    ]
    response = await client.post(
        f"/api/videos/{video.id}/claims",
        json=VideoClaims(video_id=video.id, claims=claims).model_dump(mode="json"),
    )
    assert response.status_code == 201


async def test_list_claims_filters_by_score(
    api_key_client: AsyncTestClient[Litestar], video: Video
) -> None:
    await add_scored_claims(api_key_client, video, [1.0, 2.5, 3.0, 5.0, None])
    response = await api_key_client.get(
        "/api/claims", params={"min_score": 2.5, "max_score": 3, "limit": 10, "offset": 0}
    )
    assert response.status_code == 200
    body = response.json()
    assert {c["metadata"]["score"] for c in body["data"]} == {2.5, 3.0}
    assert body["total"] == 2
    assert body["total_capped"] is False


async def test_list_claims_count_stops_at_the_cap(
    api_key_client: AsyncTestClient[Litestar], video: Video, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(claims_repo, "COUNT_CAP", 2)
    params = {"min_score": 2.5, "limit": 10, "offset": 0}
    await add_scored_claims(api_key_client, video, [3.0, 3.0])
    body = (await api_key_client.get("/api/claims", params=params)).json()
    assert body["total"] == 2 and body["total_capped"] is False

    await add_scored_claims(api_key_client, video, [4.0])
    body = (await api_key_client.get("/api/claims", params=params)).json()
    assert body["total"] == 2 and body["total_capped"] is True
    assert len(body["data"]) == 3  # the page itself isn't cut


def claims_with_scores(scores: list[Any]) -> dict[str, Any]:
    """A claims request body, as raw JSON so that scores can be invalid."""
    return {
        "claims": [
            {
                "id": str(uuid4()),
                "claim": f"claim {i}",
                "start_time_s": i,
                "metadata": {"score": score},
            }
            for i, score in enumerate(scores)
        ]
    }


@mark.parametrize(
    "score",
    ["high", "", True, {"value": 3}, 10**400],
    ids=["text", "empty", "boolean", "object", "too-big"],
)
async def test_non_numeric_score_is_rejected(
    api_key_client: AsyncTestClient[Litestar],
    video: Video,
    video_claims: VideoClaims,
    score: Any,
) -> None:
    claims_url = f"/api/videos/{video.id}/claims"
    before = (await api_key_client.get(claims_url)).json()

    response = await api_key_client.post(
        claims_url, json=claims_with_scores([3.0, score])
    )
    assert response.status_code == 400
    assert "score must be a number" in response.json()["detail"]

    response = await api_key_client.patch(
        f"{claims_url}/{video_claims.claims[0].id}/metadata", json={"score": score}
    )
    assert response.status_code == 400
    assert "score must be a number" in response.json()["detail"]

    assert (await api_key_client.get(claims_url)).json() == before


@mark.parametrize("score", [3, 2.5, "3.5", None])
async def test_numeric_or_null_score_is_accepted(
    api_key_client: AsyncTestClient[Litestar],
    video: Video,
    video_claims: VideoClaims,
    score: Any,
) -> None:
    claims_url = f"/api/videos/{video.id}/claims"
    response = await api_key_client.post(claims_url, json=claims_with_scores([score]))
    assert response.status_code == 201

    response = await api_key_client.patch(
        f"{claims_url}/{video_claims.claims[0].id}/metadata", json={"score": score}
    )
    assert response.status_code == 200
    assert response.json()["data"]["score"] == score
