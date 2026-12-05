"""Extract a video's audio track for speech recognition.

Audio goes to the transcription engine as 16 kHz mono Opus: that is the rate
Whisper consumes, and at 24 kbps it is about a twentieth of the MP4's size, which
keeps the data leaving GCP small.
"""

import asyncio
import json
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import storage

OPUS_BITRATE = "24k"

# ffmpeg and ffprobe are killed after this long. Encoding a 30-minute file takes
# a few seconds; a hung process would otherwise hold the transcription slot.
SUBPROCESS_TIMEOUT_S = 300.0

_storage_client: storage.Client | None = None


class VideoNotFoundError(Exception):
    """The video's file is not in the bucket. Retrying will not help."""


class NoAudioError(Exception):
    """The file has no audio stream, so there is nothing to transcribe."""


class AudioExtractionError(Exception):
    """ffmpeg or ffprobe failed on the file."""


class AudioTooLongError(Exception):
    def __init__(self, duration_s: float) -> None:
        super().__init__(f"audio is {duration_s:.0f} s long")
        self.duration_s = duration_s


def _client() -> storage.Client:
    global _storage_client
    if _storage_client is None:
        _storage_client = storage.Client()
    return _storage_client


def _download(bucket: str, path: str, dest: Path) -> None:
    try:
        _client().bucket(bucket).blob(path).download_to_filename(str(dest))
    except NotFound as exc:
        raise VideoNotFoundError(f"gs://{bucket}/{path} does not exist") from exc


async def download_from_gcs(bucket: str, path: str, dest: Path) -> None:
    # Downloaded to a file rather than piped into ffmpeg: an MP4 whose index is at
    # the end of the file cannot be read from a pipe.
    await asyncio.to_thread(_download, bucket, path, dest)


async def _run(*args: str) -> bytes:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            proc.communicate(), timeout=SUBPROCESS_TIMEOUT_S
        )
    except BaseException:
        # Timed out or cancelled: don't leave the child running.
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    if proc.returncode != 0:
        message = stderr.decode(errors="replace")[-500:]
        raise AudioExtractionError(
            f"{args[0]} exited with {proc.returncode}: {message}"
        )
    return stdout


async def _probe(source: str) -> dict:
    out = await _run(
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "a",
        "-show_entries",
        "stream=index:format=duration",
        "-of",
        "json",
        source,
    )
    return json.loads(out)


def _duration(probe: dict) -> float | None:
    duration = probe.get("format", {}).get("duration")
    return None if duration is None else float(duration)


async def extract_opus(source: str, dest: Path, max_s: float) -> float:
    """Write the audio of `source` (a path or URL) to `dest` as Ogg Opus.

    Returns the audio's duration in seconds. Raises NoAudioError when the file
    has no audio stream, and AudioTooLongError when it is longer than `max_s`.
    """
    probe = await _probe(source)
    if not probe.get("streams"):
        raise NoAudioError(f"{source} has no audio stream")
    # Checked before encoding where the container says how long it is, so a long
    # video is not transcoded only to be skipped.
    source_s = _duration(probe)
    if source_s is not None and source_s > max_s:
        raise AudioTooLongError(source_s)

    await _run(
        "ffmpeg",
        "-nostdin",
        "-v",
        "error",
        "-y",
        "-i",
        source,
        "-vn",
        "-ac",
        "1",
        "-ar",
        "16000",
        "-c:a",
        "libopus",
        "-b:a",
        OPUS_BITRATE,
        "-application",
        "voip",
        "-f",
        "ogg",
        str(dest),
    )

    duration = _duration(await _probe(str(dest)))
    if duration is None:
        raise AudioExtractionError(f"could not read the duration of {dest}")
    if duration > max_s:
        raise AudioTooLongError(duration)
    return duration
