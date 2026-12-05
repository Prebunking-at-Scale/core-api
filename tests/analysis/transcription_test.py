import asyncio
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
from structlog.testing import capture_logs

from core.analysis import transcription, whisper
from core.analysis.whisper import WhisperClient, WhisperSettings
from core.models import Video

SETTINGS = WhisperSettings(
    endpoint="whisper-transcription",
    api_key="test",
    max_concurrent=1,
    max_speed=1000,
    request_timeout_s=30,
    max_audio_s=60,
)

needs_ffmpeg = pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="needs ffmpeg")


def _lavfi(tmp_path: Path, name: str, *inputs: str) -> Path:
    out = tmp_path / name
    args = ["ffmpeg", "-v", "error", "-y"]
    for source in inputs:
        args += ["-f", "lavfi", "-i", source]
    subprocess.run([*args, "-t", "3", str(out)], check=True)
    return out


class FakeClient(WhisperClient):
    def __init__(self, response: dict[str, Any] | Exception) -> None:
        super().__init__(SETTINGS)
        self.response = response
        self.calls: list[tuple[int, float]] = []

    async def transcribe(self, audio: bytes, duration_s: float) -> dict[str, Any]:
        self.calls.append((len(audio), duration_s))
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


@pytest.fixture
def use_whisper(monkeypatch):
    def install(response: dict[str, Any] | Exception) -> FakeClient:
        client = FakeClient(response)
        monkeypatch.setattr(transcription, "VIDEO_STORAGE_BUCKET_NAME", "local")
        monkeypatch.setattr(transcription, "_backend", transcription.Backend.WHISPER)
        monkeypatch.setattr(transcription, "_whisper_settings", SETTINGS)
        monkeypatch.setattr(transcription, "_whisper_client", client)
        monkeypatch.setattr(
            transcription, "_whisper_slots", transcription.asyncio.Semaphore(1)
        )
        return client

    return install


def _video(source: Path) -> Video:
    return Video(
        title="t",
        description="d",
        platform="tiktok",
        source_url=str(source),
        destination_path="x",
        uploaded_at=None,
    )


def _outcome_line(logs: list[dict[str, Any]]) -> dict[str, Any]:
    (line,) = [entry for entry in logs if entry["event"] == "transcribed video"]
    return line


RESPONSE = {
    "language": "hr",
    "language_probability": 0.97,
    "duration": 3.0,
    "segments": [
        {"start": 0.2, "end": 1.0, "text": " Kada ja postanem"},
        {"start": 1.0, "end": 2.0, "text": " predsednik."},
        {"start": 2.0, "end": 3.0, "text": " Hrv" + "v" * 50},
    ],
}


@needs_ffmpeg
async def test_whisper_transcribes_audio_into_sentences(tmp_path, use_whisper):
    client = use_whisper(RESPONSE)
    source = _lavfi(tmp_path, "clip.mp4", "sine=frequency=440")

    with capture_logs() as logs:
        sentences = await transcription.transcribe(_video(source))

    assert sentences is not None
    assert [(s.text, s.start_time_s, s.source, s.language) for s in sentences] == [
        ("Kada ja postanem predsednik.", 0.2, "audio", "hr")
    ]
    ((audio_bytes, duration_s),) = client.calls
    assert 0 < audio_bytes < 20_000
    assert duration_s == pytest.approx(3.0, abs=0.1)
    line = _outcome_line(logs)
    assert line["outcome"] == "success"
    assert line["backend"] == "whisper"
    assert line["log_level"] == "info"
    assert line["segments_dropped"] == 1
    assert line["audio_s"] == pytest.approx(3.0, abs=0.1)


@needs_ffmpeg
async def test_video_without_audio_has_no_speech(tmp_path, use_whisper):
    client = use_whisper(RESPONSE)
    source = _lavfi(tmp_path, "silent.mp4", "testsrc=size=64x64:rate=5")

    with capture_logs() as logs:
        sentences = await transcription.transcribe(_video(source))

    assert sentences == []
    assert client.calls == []
    line = _outcome_line(logs)
    assert line["outcome"] == "no_speech"
    assert line["reason"] == "no_audio_stream"


@needs_ffmpeg
async def test_hallucination_only_has_no_speech(tmp_path, use_whisper):
    use_whisper(RESPONSE | {"segments": [{"start": 0.0, "end": 1.0, "text": "You"}]})
    source = _lavfi(tmp_path, "clip.mp4", "sine=frequency=440")

    with capture_logs() as logs:
        sentences = await transcription.transcribe(_video(source))

    assert sentences == []
    assert _outcome_line(logs)["outcome"] == "no_speech"


@needs_ffmpeg
async def test_long_audio_is_skipped(tmp_path, use_whisper, monkeypatch):
    client = use_whisper(RESPONSE)
    monkeypatch.setattr(
        transcription,
        "_whisper_settings",
        WhisperSettings(**(SETTINGS.__dict__ | {"max_audio_s": 1})),
    )
    source = _lavfi(tmp_path, "clip.mp4", "sine=frequency=440")

    with capture_logs() as logs:
        assert await transcription.transcribe(_video(source)) is None

    assert client.calls == []
    line = _outcome_line(logs)
    assert line["outcome"] == "skipped"
    assert line["reason"] == "too_long"
    assert line["audio_s"] == pytest.approx(3.0, abs=0.1)
    assert line["log_level"] == "warning"


@needs_ffmpeg
async def test_endpoint_failure_is_logged(tmp_path, use_whisper):
    use_whisper(whisper.TranscriptionError("whisper endpoint returned 503"))
    source = _lavfi(tmp_path, "clip.mp4", "sine=frequency=440")

    with capture_logs() as logs:
        assert await transcription.transcribe(_video(source)) is None

    line = _outcome_line(logs)
    assert line["outcome"] == "failed"
    assert line["failure_reason"] == "TranscriptionError"
    assert line["log_level"] == "error"


def test_configure_rejects_unknown_backend():
    with pytest.raises(ValueError):
        transcription.configure("chirp")


def test_configure_whisper_needs_its_settings(monkeypatch):
    monkeypatch.delenv("VAST_API_KEY", raising=False)
    with pytest.raises(KeyError):
        transcription.configure("whisper")


class FakeEndpoint:
    def __init__(self, results: list[dict[str, Any] | Exception]) -> None:
        self.results = results
        self.calls: list[dict[str, Any]] = []

    async def request(self, route, payload, cost, timeout):
        self.calls.append(
            {"route": route, "payload": payload, "cost": cost, "timeout": timeout}
        )
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


def _client_with(
    monkeypatch, results: list[dict[str, Any] | Exception]
) -> tuple[WhisperClient, FakeEndpoint]:
    monkeypatch.setattr(whisper, "RETRY_BACKOFF_S", 0)
    client = WhisperClient(SETTINGS)
    endpoint = FakeEndpoint(results)
    client._endpoint = endpoint
    return client, endpoint


async def test_client_retries_unauthorised_worker(monkeypatch):
    # The SDK retries 5xx itself; a 401 comes back to us and is worth a retry,
    # which is routed to another worker.
    ok = {"ok": True, "status": 200, "response": RESPONSE}
    client, endpoint = _client_with(
        monkeypatch, [{"ok": False, "status": 401, "text": "bad signature"}, ok]
    )

    assert await client.transcribe(b"audio", 3.0) == RESPONSE
    assert len(endpoint.calls) == 2
    payload = endpoint.calls[0]["payload"]
    assert payload == {"audio_base64": "YXVkaW8=", "duration_s": 3.0}
    assert endpoint.calls[0]["cost"] == 3.0


async def test_client_does_not_retry_rejected_requests(monkeypatch):
    client, endpoint = _client_with(
        monkeypatch, [{"ok": False, "status": 422, "text": "bad audio"}]
    )

    with pytest.raises(whisper.TranscriptionError):
        await client.transcribe(b"audio", 3.0)
    assert len(endpoint.calls) == 1


async def test_client_retries_an_attempt_that_stalls(monkeypatch):
    class StallsOnce(FakeEndpoint):
        async def request(self, route, payload, cost, timeout):
            if not self.calls:
                self.calls.append({"timeout": timeout})
                await asyncio.sleep(3600)
            return await super().request(route, payload, cost, timeout)

    monkeypatch.setattr(whisper, "RETRY_BACKOFF_S", 0)
    client = WhisperClient(
        WhisperSettings(**(SETTINGS.__dict__ | {"request_timeout_s": 0.3}))
    )
    endpoint = StallsOnce([{"ok": True, "status": 200, "response": RESPONSE}])
    client._endpoint = endpoint

    # The first attempt is cut off at its share of the deadline (0.1 s), which
    # leaves time for a second.
    assert await client.transcribe(b"audio", 3.0) == RESPONSE
    assert len(endpoint.calls) == 2
    assert endpoint.calls[0]["timeout"] == pytest.approx(0.1, abs=0.02)


@needs_ffmpeg
async def test_pacing_holds_the_slot_but_not_the_caller(
    tmp_path, use_whisper, monkeypatch
):
    use_whisper(RESPONSE)
    monkeypatch.setattr(
        transcription,
        "_whisper_settings",
        WhisperSettings(**(SETTINGS.__dict__ | {"max_speed": 0.01})),
    )
    source = _lavfi(tmp_path, "clip.mp4", "sine=frequency=440")

    started = transcription.time.monotonic()
    sentences = await transcription.transcribe(_video(source))

    assert sentences
    assert transcription.time.monotonic() - started < 30
    assert transcription._whisper_slots is not None
    assert transcription._whisper_slots.locked()
