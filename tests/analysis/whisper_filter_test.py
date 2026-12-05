import pytest

from core.analysis.whisper_filter import Segment, clean_segments, to_sentences

# Texts below are Whisper large-v3-turbo output on PAS clips from the AI-2834
# sample, shortened.


def _texts(segments: list[Segment]) -> list[str]:
    return [s.text for s in segments]


@pytest.mark.parametrize(
    "text",
    [
        "Hrv" + "v" * 150,
        "I'm a woman, " * 40,
        "nekaj " * 80 + "ne",
        "Subtitles by the Amara.org community",
    ],
)
def test_drops_segment_that_is_only_a_hallucination(text):
    real = Segment(0.0, "My jsme parlamentní demokracie.")
    assert _texts(clean_segments([real, Segment(5.0, text)])) == [real.text]


def test_cuts_loop_to_one_copy_and_keeps_words_around_it():
    text = (
        "Bu bağlamda ciddi bir tehdit var, "
        + "her zaman, " * 5
        + "ancak bir savaş noktasına taşımak istiyorlar."
    )
    assert _texts(clean_segments([Segment(0.0, text)])) == [
        "Bu bağlamda ciddi bir tehdit var, her zaman, "
        "ancak bir savaş noktasına taşımak istiyorlar."
    ]


def test_drops_segment_that_is_mostly_loop():
    text = "Merya'nın Kastelörizi'nin " + "her zaman, " * 30
    assert clean_segments([Segment(0.0, text)]) == []


def test_keeps_speech_after_an_opening_loop():
    text = "Ne, " * 6 + "to nije istina. Vlada je to rekla prošle godine u saboru."
    assert _texts(clean_segments([Segment(0.0, text)])) == [
        "Ne, to nije istina. Vlada je to rekla prošle godine u saboru."
    ]


def test_long_numbers_are_not_loops():
    text = "Dug je narastao na 1000000000000 eura."
    assert _texts(clean_segments([Segment(0.0, text)])) == [text]


def test_cuts_single_word_loop():
    text = "Հոստ դոտխից իլսանցթեր միներպին ունեք է այլի, որ " + "դկոյն " * 6
    assert _texts(clean_segments([Segment(0.0, text)])) == [
        "Հոստ դոտխից իլսանցթեր միներպին ունեք է այլի, որ դկոյն"
    ]


def test_collapses_segments_repeated_back_to_back():
    segments = [Segment(float(i), "I'm going to see you.") for i in range(16)]
    segments.append(Segment(16.0, "Come on, Nysang."))
    assert _texts(clean_segments(segments)) == [
        "I'm going to see you.",
        "Come on, Nysang.",
    ]


def test_collapses_alternating_segments():
    segments = [
        Segment(float(i), text)
        for i, text in enumerate(["Yes.", "Come on, come on."] * 6)
    ]
    assert _texts(clean_segments(segments)) == ["Yes.", "Come on, come on."]


@pytest.mark.parametrize("text", ["You", "Thank you.", "Terima kasih."])
def test_stock_phrase_alone_means_no_speech(text):
    assert clean_segments([Segment(0.0, text)]) == []


def test_stock_phrase_inside_speech_is_kept():
    segments = [Segment(0.0, "Danas je sjednica vlade."), Segment(3.0, "Thank you.")]
    assert _texts(clean_segments(segments)) == [s.text for s in segments]


@pytest.mark.parametrize(
    "texts",
    [
        # Real speech that repeats, but below the loop thresholds.
        ["Igen.", "Szülés után.", "Igen.", "Igen.", "Igen.", "Begénylen."],
        ["Tomur.", "Tomur.", "Tomur.", "Tomur gel."],
        ["Шедрик, шедрик, шедривочка, прилетела ластівочка."],
        ["Десять. Девять. Девять. Восемь. Семь."],
        # Armenian and Slovenian compress well but are not loops.
        [
            "Նախանշված ժամին հրետանային ստորաբաժանումը մեկնարկում է համալիր "
            "պարապմունքները։"
        ],
    ],
)
def test_keeps_real_speech(texts):
    segments = [Segment(float(i), t) for i, t in enumerate(texts)]
    assert _texts(clean_segments(segments)) == texts


def test_to_sentences_joins_segments_until_sentence_end():
    segments = [
        Segment(0.4, "Kada ja postanem predsednik"),
        Segment(2.1, "debeli ljudi će dobivati liposukciju."),
        Segment(5.0, "Vrijeme je kampanje!"),
        Segment(7.2, "Ovakvi ljudi"),
    ]
    assert to_sentences(segments) == [
        Segment(
            0.4, "Kada ja postanem predsednik debeli ljudi će dobivati liposukciju."
        ),
        Segment(5.0, "Vrijeme je kampanje!"),
        Segment(7.2, "Ovakvi ljudi"),
    ]


def test_to_sentences_splits_unpunctuated_text():
    segments = [Segment(float(i), "la " * 50) for i in range(4)]
    assert len(to_sentences(segments)) == 2
