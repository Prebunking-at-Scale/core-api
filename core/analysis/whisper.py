"""Transcribe audio with Whisper on the vast.ai serverless endpoint.

The endpoint runs whisper-large-v3-turbo (FullFact/vast-transcription-server).
Audio goes in the request body as base64 Ogg Opus. A signed GCS URL would need
the service account to be able to sign blobs, which it cannot today.
"""

import asyncio
import base64
import os
from dataclasses import dataclass
from typing import Any, cast

import structlog

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class WhisperSettings:
    endpoint: str
    api_key: str
    # Transcriptions each core-api process runs at once. A scraper burst queues
    # here instead of reaching the endpoint.
    max_concurrent: int
    # Audio seconds per wall-clock second each process may send. A transcription
    # holds its slot until audio_s / max_speed seconds have passed, so a backlog
    # drains at a bounded rate instead of filling the endpoint, which is shared
    # with audio-transcriber and capped at two workers.
    max_speed: float
    # Deadline for one request, covering routing, waiting for a worker and every
    # retry. The vast.ai SDK otherwise retries a failing worker forever.
    request_timeout_s: float
    # Longer audio is not sent: its base64 body would be too large for one
    # request. PAS videos are almost all under 10 minutes.
    max_audio_s: float

    @classmethod
    def from_env(cls) -> "WhisperSettings":
        return cls(
            endpoint=os.environ["WHISPER_VAST_ENDPOINT"],
            api_key=os.environ["VAST_API_KEY"],
            max_concurrent=int(os.environ["WHISPER_MAX_CONCURRENT"]),
            max_speed=float(os.environ["WHISPER_MAX_SPEED"]),
            request_timeout_s=float(os.environ["WHISPER_REQUEST_TIMEOUT_S"]),
            max_audio_s=float(os.environ["WHISPER_MAX_AUDIO_S"]),
        )


class TranscriptionError(Exception):
    """A request to the endpoint failed.

    `retryable` is False when another identical attempt would fail the same way.
    """

    def __init__(self, message: str, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable


ATTEMPTS = 3
RETRY_BACKOFF_S = 5.0


class WhisperClient:
    def __init__(self, settings: WhisperSettings) -> None:
        self._settings = settings
        self._serverless: Any = None
        self._endpoint: Any = None
        self._lock = asyncio.Lock()

    async def transcribe(self, audio: bytes, duration_s: float) -> dict[str, Any]:
        """Return the endpoint's response: language, language_probability, segments.

        No language is sent, so Whisper detects it. PAS has languages Whisper has
        no code for (Montenegrin), and a wrong hint is worse than none.
        """
        payload = {
            "audio_base64": base64.b64encode(audio).decode(),
            "duration_s": duration_s,
        }
        return await asyncio.wait_for(
            self._request(payload, cost=duration_s),
            timeout=self._settings.request_timeout_s,
        )

    async def _request(self, payload: dict[str, Any], cost: float) -> dict[str, Any]:
        for attempt in range(1, ATTEMPTS + 1):
            try:
                return await self._attempt(payload, cost)
            except Exception as exc:
                if attempt == ATTEMPTS or not getattr(exc, "retryable", True):
                    raise
                logger.warning(
                    "whisper request failed, retrying",
                    attempt=attempt,
                    failure_reason=type(exc).__name__,
                    error=str(exc)[:500],
                )
                await asyncio.sleep(RETRY_BACKOFF_S * attempt)
        raise AssertionError("unreachable: the last attempt returns or raises")

    async def _attempt(self, payload: dict[str, Any], cost: float) -> dict[str, Any]:
        endpoint = await self._ensure_endpoint()
        result = await endpoint.request(
            "/transcribe",
            payload,
            cost=cost,
            timeout=self._settings.request_timeout_s,
        )
        # The SDK returns non-2xx responses instead of raising. Without this check
        # an error body, which has no segments, would read as "no speech".
        if not result.get("ok"):
            status = result.get("status")
            raise TranscriptionError(
                f"whisper endpoint returned {status}: {str(result.get('text', ''))[:500]}",
                # 5xx and transport failures may pass on another worker. A 4xx means
                # the engine rejected the request, except 401: a worker whose route
                # signature does not verify rejects everything, and a retry is routed
                # to a different worker.
                retryable=not isinstance(status, int) or status >= 500 or status == 401,
            )
        return cast(dict[str, Any], result["response"])

    async def _ensure_endpoint(self) -> Any:
        if self._endpoint is not None:
            return self._endpoint
        async with self._lock:
            if self._endpoint is None:
                from vastai import Serverless

                serverless = Serverless(api_key=self._settings.api_key)
                await serverless.__aenter__()
                self._serverless = serverless
                self._endpoint = await serverless.get_endpoint(
                    name=self._settings.endpoint
                )
        return self._endpoint

    async def close(self) -> None:
        if self._serverless is not None:
            await self._serverless.__aexit__(None, None, None)
            self._serverless = None
            self._endpoint = None
