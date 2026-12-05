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

_storage_client: storage.Client | None = None


class VideoNotFoundError(Exception):
    """The video's file is not in the bucket. Retrying will not help."""


class NoAudioError(Exception):
    """The file has no audio stream, so there is nothing to transcribe."""


class AudioExtractionError(Exception):
    """ffmpeg or ffprobe failed on the file."""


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
    stdout, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise AudioExtractionError(
            f"{args[0]} exited with {proc.returncode}: {stderr.decode()[-500:]}"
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


async def extract_opus(source: str, dest: Path) -> float:
    """Write the audio of `source` (a path or URL) to `dest` as Ogg Opus.

    Returns the audio's duration in seconds. Raises NoAudioError when the file
    has no audio stream.
    """
    if not (await _probe(source)).get("streams"):
        raise NoAudioError(f"{source} has no audio stream")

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

    duration = (await _probe(str(dest))).get("format", {}).get("duration")
    if duration is None:
        raise AudioExtractionError(f"could not read the duration of {dest}")
    return float(duration)
