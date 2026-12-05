"""Clean up Whisper output before it is stored.

Whisper loops on music and noise ("Hrvvvv…", "I'm a woman, I'm a woman, …") and
invents a short stock phrase ("You", "Thank you.") for clips with no speech. The
rules here are tuned on the AI-2834 sample of 155 PAS clips to remove those and
nothing else: a loop is collapsed to one copy rather than dropped, so real words
around it survive. The engine's responses carry no per-segment confidence, so
these rules work on the text alone.

Whisper's own compression-ratio check (gzip ratio above 2.4) is not used: over
whole segments it also flags real Armenian, Romanian and Slovenian speech, which
compresses well.
"""

import re
import unicodedata
from dataclasses import dataclass

# One character repeated this many times in a row is never speech ("Hrvvvvv…").
CHAR_RUN = 10

# A phrase of up to MAX_LOOP_WORDS words repeated back to back at least this many
# times is a loop. Single words need more copies: "no, no, no" is real speech.
MAX_LOOP_WORDS = 6
MIN_PHRASE_REPEATS = 4
MIN_WORD_REPEATS = 6

# A segment whose loops are at least this share of its words is dropped whole.
LOOP_SHARE = 0.8

# The same for whole segments: a run of up to MAX_LOOP_SEGMENTS segments repeated
# back to back MIN_SEGMENT_REPEATS times ("Yes." "Come on, come on." "Yes." …).
MAX_LOOP_SEGMENTS = 3
MIN_SEGMENT_REPEATS = 4

# The whole transcript being one of these means there was no speech: Whisper
# writes them for silence and music. Compared after normalise().
NO_SPEECH_PHRASES = frozenset(
    {
        "you",
        "thank you",
        "thanks for watching",
        "thank you for watching",
        "terima kasih",
        "продолжение следует",
        "sous titrage st 501",
    }
)

# Subtitle credits Whisper learnt from its training data. A segment containing
# one is dropped wherever it appears.
CREDIT_MARKERS = ("amara.org", "dimatorzok")

# A sentence ends at one of these. Includes the Armenian full stop (։), the
# Devanagari danda (।), Arabic and CJK marks.
SENTENCE_END = re.compile(r"[.!?…։।؟。！？]['\"”’»)\]]*$")

# Segments are merged into a sentence until one ends with SENTENCE_END, up to
# this many characters, so unpunctuated output (songs, some languages) still
# splits.
MAX_SENTENCE_CHARS = 400


@dataclass(frozen=True)
class Segment:
    start: float
    text: str


def normalise(text: str) -> str:
    """Lowercase, strip punctuation and collapse spaces, for comparing texts."""
    kept = "".join(
        ch if not unicodedata.category(ch).startswith("P") else " "
        for ch in text.lower()
    )
    return " ".join(kept.split())


def _has_char_run(text: str) -> bool:
    # Letters only: "1000000000" is a number, not a loop.
    return re.search(rf"([^\W\d_])\1{{{CHAR_RUN - 1},}}", text) is not None


def _loop_at(
    keys: list[str], i: int, max_n: int, min_repeats: int, min_single: int
) -> tuple[int, int] | None:
    """The (length, repeats) of a loop starting at keys[i], if there is one.

    A run of n keys is a loop when it repeats at least `min_repeats` times in a
    row (`min_single` times when n is 1). Empty keys never form a loop.
    """
    for n in range(1, max_n + 1):
        unit = keys[i : i + n]
        if len(unit) < n or not all(unit):
            return None
        repeats = 1
        while keys[i + repeats * n : i + (repeats + 1) * n] == unit:
            repeats += 1
        if repeats >= (min_single if n == 1 else min_repeats):
            return n, repeats
    return None


def _loop_free(
    keys: list[str], max_n: int, min_repeats: int, min_single: int
) -> list[int]:
    """Indexes of `keys` to keep when every loop is cut to one copy."""
    kept: list[int] = []
    i = 0
    while i < len(keys):
        loop = _loop_at(keys, i, max_n, min_repeats, min_single)
        if loop:
            n, repeats = loop
            kept.extend(range(i, i + n))
            i += n * repeats
        else:
            kept.append(i)
            i += 1
    return kept


def collapse_loops(text: str) -> str:
    """Cut every phrase repeated back to back too many times to one copy.

    Returns "" when loops make up at least LOOP_SHARE of the words: such a
    segment is hallucination ("I'm a woman, I'm a woman, …"). Otherwise the
    words outside the loops are kept.
    """
    words = text.split()
    keys = [normalise(w) for w in words]
    kept = _loop_free(keys, MAX_LOOP_WORDS, MIN_PHRASE_REPEATS, MIN_WORD_REPEATS)
    if len(kept) == len(words):
        return text
    if len(words) - len(kept) >= LOOP_SHARE * len(words):
        return ""
    return " ".join(words[i] for i in kept)


def clean_segments(segments: list[Segment]) -> list[Segment]:
    """Drop or shorten hallucinated segments. Returns [] for a clip with no speech."""
    cleaned: list[Segment] = []
    for seg in segments:
        text = seg.text.strip()
        if not text or _has_char_run(text):
            continue
        if any(marker in text.lower() for marker in CREDIT_MARKERS):
            continue
        text = collapse_loops(text)
        if not normalise(text):
            continue
        cleaned.append(Segment(start=seg.start, text=text))

    keys = [normalise(seg.text) for seg in cleaned]
    kept = _loop_free(keys, MAX_LOOP_SEGMENTS, MIN_SEGMENT_REPEATS, MIN_SEGMENT_REPEATS)
    deduped = [cleaned[i] for i in kept]

    if normalise(" ".join(s.text for s in deduped)) in NO_SPEECH_PHRASES:
        return []
    return deduped


def to_sentences(segments: list[Segment]) -> list[Segment]:
    """Join segments into sentences. Each sentence starts when its first segment does."""
    sentences: list[Segment] = []
    start: float | None = None
    parts: list[str] = []
    for seg in segments:
        if start is None:
            start = seg.start
        parts.append(seg.text)
        text = " ".join(parts)
        if SENTENCE_END.search(text) or len(text) >= MAX_SENTENCE_CHARS:
            sentences.append(Segment(start=start, text=text))
            start, parts = None, []
    if start is not None:
        sentences.append(Segment(start=start, text=" ".join(parts)))
    return sentences
