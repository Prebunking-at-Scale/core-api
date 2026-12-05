"""Choose the transcription backend and log one line per transcribed video.

TRANSCRIPTION_BACKEND picks the backend:

- `whisper`: audio only, on the vast.ai Whisper endpoint. On-screen text is not
  transcribed.
- `gemini`: the original Gemini video prompt, which also reads on-screen text.
  Kept as the fallback until Whisper is proven in prod.

Every video logs "transcribed video" with an `outcome` of `success`,
`no_speech`, `skipped` or `failed`, and the `backend`. Alerts count these lines
(AI-2838), so the message and field names are an interface with
pas-infrastructure.
"""

import asyncio
import tempfile
import time
from enum import StrEnum
from pathlib import Path
from typing import Any

import structlog

from core.analysis import audio, genai, whisper_filter
from core.analysis.genai import Sentence
from core.analysis.whisper import WhisperClient, WhisperSettings
from core.config import VIDEO_STORAGE_BUCKET_NAME
from core.models import Video

logger = structlog.get_logger(__name__)


class Backend(StrEnum):
    GEMINI = "gemini"
    WHISPER = "whisper"


class Outcome(StrEnum):
    SUCCESS = "success"
    NO_SPEECH = "no_speech"
    SKIPPED = "skipped"
    FAILED = "failed"


class _Skip(Exception):
    """Ends a transcription early with an outcome that is not a failure."""

    def __init__(self, outcome: Outcome, reason: str, **fields: Any) -> None:
        super().__init__(reason)
        self.outcome = outcome
        self.reason = reason
        self.fields = fields


_backend: Backend | None = None
_whisper_settings: WhisperSettings | None = None
_whisper_client: WhisperClient | None = None
_whisper_slots: asyncio.Semaphore | None = None


def configure(backend: str) -> None:
    """Select the backend. Called at startup so a bad setting stops the app."""
    global _backend, _whisper_settings, _whisper_client, _whisper_slots
    selected = Backend(backend)
    if selected is Backend.WHISPER:
        settings = WhisperSettings.from_env()
        _whisper_settings = settings
        _whisper_client = WhisperClient(settings)
        _whisper_slots = asyncio.Semaphore(settings.max_concurrent)
    _backend = selected


async def close() -> None:
    if _whisper_client is not None:
        await _whisper_client.close()


async def transcribe(video: Video) -> list[Sentence] | None:
    """Transcribe a video. Returns None when it failed, [] when there is no speech."""
    if _backend is None:
        raise RuntimeError("transcription.configure() has not been called")

    fields: dict[str, Any] = {
        "backend": str(_backend),
        "video_id": str(video.id),
        "platform": video.platform,
    }
    started = time.monotonic()
    try:
        if _backend is Backend.WHISPER:
            sentences = await _transcribe_whisper(video, fields)
        else:
            sentences = await genai.generate_transcript(_video_uri(video))
    except _Skip as skip:
        _log(skip.outcome, started, fields | skip.fields, reason=skip.reason)
        return [] if skip.outcome is Outcome.NO_SPEECH else None
    except Exception as exc:
        _log(
            Outcome.FAILED,
            started,
            fields,
            failure_reason=type(exc).__name__,
            exc_info=exc,
        )
        return None

    outcome = Outcome.SUCCESS if sentences else Outcome.NO_SPEECH
    _log(outcome, started, fields, sentences=len(sentences))
    return sentences


def _log(
    outcome: Outcome, started: float, fields: dict[str, Any], **extra: Any
) -> None:
    # Skips are warnings: they are known gaps (files missing from the bucket,
    # very long videos), not faults in this code.
    log = {
        Outcome.FAILED: logger.error,
        Outcome.SKIPPED: logger.warning,
    }.get(outcome, logger.info)
    log(
        "transcribed video",
        outcome=str(outcome),
        duration_s=round(time.monotonic() - started, 3),
        **fields,
        **extra,
    )


def _video_uri(video: Video) -> str:
    if VIDEO_STORAGE_BUCKET_NAME == "local":
        return video.source_url
    return f"gs://{VIDEO_STORAGE_BUCKET_NAME}/{video.destination_path}"


async def _transcribe_whisper(video: Video, fields: dict[str, Any]) -> list[Sentence]:
    assert _whisper_client and _whisper_slots and _whisper_settings
    slots, settings = _whisper_slots, _whisper_settings
    queued = time.monotonic()
    await slots.acquire()
    acquired = time.monotonic()
    fields["queue_wait_s"] = round(acquired - queued, 3)
    audio_s = 0.0
    try:
        with tempfile.TemporaryDirectory(prefix="transcribe-") as tmp:
            opus, audio_s = await _extract_audio(video, Path(tmp), settings.max_audio_s)
            fields["audio_s"] = round(audio_s, 3)
            fields["audio_bytes"] = opus.stat().st_size
            request_started = time.monotonic()
            response = await _whisper_client.transcribe(opus.read_bytes(), audio_s)
            fields["request_s"] = round(time.monotonic() - request_started, 3)
    finally:
        # Pacing: the slot stays taken until audio_s / max_speed seconds after it
        # was acquired, but the caller does not wait for that, so the transcript
        # is stored straight away.
        delay = audio_s / settings.max_speed - (time.monotonic() - acquired)
        if delay > 0:
            asyncio.get_running_loop().call_later(delay, slots.release)
        else:
            slots.release()

    return _to_sentences(response, fields)


async def _extract_audio(
    video: Video, tmp: Path, max_audio_s: float
) -> tuple[Path, float]:
    opus = tmp / "audio.ogg"
    if VIDEO_STORAGE_BUCKET_NAME == "local":
        source = video.source_url
    else:
        source_path = tmp / "video"
        try:
            await audio.download_from_gcs(
                VIDEO_STORAGE_BUCKET_NAME, video.destination_path, source_path
            )
        except audio.VideoNotFoundError:
            raise _Skip(Outcome.SKIPPED, "video_not_found")
        source = str(source_path)
    try:
        audio_s = await audio.extract_opus(source, opus, max_audio_s)
    except audio.NoAudioError:
        raise _Skip(Outcome.NO_SPEECH, "no_audio_stream")
    except audio.AudioTooLongError as exc:
        raise _Skip(Outcome.SKIPPED, "too_long", audio_s=round(exc.duration_s, 3))
    return opus, audio_s


def _to_sentences(response: dict[str, Any], fields: dict[str, Any]) -> list[Sentence]:
    segments = [
        whisper_filter.Segment(start=float(s["start"]), text=str(s["text"]))
        for s in response.get("segments", [])
    ]
    cleaned = whisper_filter.clean_segments(segments)
    language = str(response.get("language", ""))
    fields["language"] = language
    fields["language_probability"] = response.get("language_probability")
    fields["segments"] = len(segments)
    fields["segments_dropped"] = len(segments) - len(cleaned)
    return [
        Sentence(
            text=s.text,
            source="audio",
            start_time_s=s.start,
            language=language,
        )
        for s in whisper_filter.to_sentences(cleaned)
    ]
