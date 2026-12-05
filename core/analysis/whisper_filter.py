"""Clean up Whisper output before it is stored.

Whisper loops on music and noise ("Hrvvvv…", "I'm a woman, I'm a woman, …") and
invents a short stock phrase ("You", "Thank you.") for clips with no speech. The
rules here are tuned on the AI-2834 sample of 155 PAS clips to remove those and
nothing else: a loop is cut to one copy, so real words around it survive, and
only the words or sentences that are hallucinated are removed. The engine's
responses carry no per-segment confidence, so these rules work on the text alone.

Whisper's own compression-ratio check (gzip ratio above 2.4) is not used: over
whole segments it also flags real Armenian, Romanian and Slovenian speech, which
compresses well.
"""

import re
import unicodedata
from dataclasses import dataclass

# A word with one letter repeated this many times in a row is removed
# ("Hrvvvvv…"). A stretched real word ("Gooooooool!") goes with it.
CHAR_RUN = 10

# A phrase of up to MAX_LOOP_WORDS words repeated back to back at least this many
# times is a loop. Single words need more copies: "no, no, no" is real speech.
MAX_LOOP_WORDS = 6
MIN_PHRASE_REPEATS = 4
MIN_WORD_REPEATS = 6

# A segment is dropped whole when loops are at least LOOP_SHARE of its words and
# one of them repeats at least HALLUCINATION_REPEATS times. The sample's loops
# repeat 15 to 80 times; a chant ("Lock her up" x5) is cut to one copy instead.
LOOP_SHARE = 0.8
HALLUCINATION_REPEATS = 12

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

# Subtitle credits Whisper learnt from its training data. The sentence that
# contains one is removed wherever it appears.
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


# Letters only: "1000000000" is a number, not a loop.
_CHAR_RUN = re.compile(rf"([^\W\d_])\1{{{CHAR_RUN - 1},}}")
_SENTENCE_SPLIT = re.compile(r"(?<=[.!?…։।؟。！？])\s+")


def _remove_char_runs(text: str) -> str:
    return " ".join(w for w in text.split() if not _CHAR_RUN.search(w))


def _remove_credits(text: str) -> str:
    sentences = _SENTENCE_SPLIT.split(text)
    return " ".join(
        s for s in sentences if not any(m in s.lower() for m in CREDIT_MARKERS)
    )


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
) -> tuple[list[int], int]:
    """Indexes of `keys` to keep when every loop is cut to one copy, and the
    most times any loop repeated."""
    kept: list[int] = []
    most = 0
    i = 0
    while i < len(keys):
        loop = _loop_at(keys, i, max_n, min_repeats, min_single)
        if loop:
            n, repeats = loop
            kept.extend(range(i, i + n))
            i += n * repeats
            most = max(most, repeats)
        else:
            kept.append(i)
            i += 1
    return kept, most


def collapse_loops(text: str) -> str:
    """Cut every phrase repeated back to back too many times to one copy.

    Returns "" for a segment that is nearly all one long loop ("I'm a woman,
    I'm a woman, …"); see HALLUCINATION_REPEATS.
    """
    words = text.split()
    keys = [normalise(w) for w in words]
    kept, most = _loop_free(keys, MAX_LOOP_WORDS, MIN_PHRASE_REPEATS, MIN_WORD_REPEATS)
    if len(kept) == len(words):
        return text
    looped = len(words) - len(kept)
    if most >= HALLUCINATION_REPEATS and looped >= LOOP_SHARE * len(words):
        return ""
    return " ".join(words[i] for i in kept)


def clean_segments(segments: list[Segment]) -> list[Segment]:
    """Drop or shorten hallucinated segments. Returns [] for a clip with no speech."""
    cleaned: list[Segment] = []
    for seg in segments:
        text = collapse_loops(_remove_credits(_remove_char_runs(seg.text.strip())))
        if not normalise(text):
            continue
        cleaned.append(Segment(start=seg.start, text=text))

    keys = [normalise(seg.text) for seg in cleaned]
    kept, _ = _loop_free(
        keys, MAX_LOOP_SEGMENTS, MIN_SEGMENT_REPEATS, MIN_SEGMENT_REPEATS
    )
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
