"""Keep reports of observed floods distinct from generic risk statements."""

import re

_CONDITIONAL = re.compile(
    r"\b(?:nếu|trong trường hợp|đề phòng|phòng chống|ứng phó với nguy cơ|"
    r"có thể xảy ra|nguy cơ|dự báo|chưa xảy ra|không xảy ra)\b"
    r"|\bkhi\s+(?:(?:thiên tai|mưa)[, ]+)*(?:mưa\s+)?lũ(?: quét)?\s+xảy ra\b",
    re.IGNORECASE,
)
_HAZARD = re.compile(r"\b(?:lũ|ngập|sạt lở)\b", re.IGNORECASE)


def hypothetical(text):
    return bool(_CONDITIONAL.search(text))


def only_risk(text):
    sentences = [s for s in re.split(r"[.!?;\n]", text) if _HAZARD.search(s)]
    return bool(sentences) and all(hypothetical(s) for s in sentences)


_LOCAL = re.compile(
    r"\b(?:Sơn La|Mường La|Mường Chanh|Mộc Châu|Mai Sơn|Quỳnh Nhai|Bắc Yên|"
    r"Phù Yên|Thuận Châu|Yên Châu|Sốp Cộp|Vân Hồ|Nậm Păm|Chiềng Khương|"
    r"(?:xã|huyện|thị trấn) Sông Mã)\b",
    re.IGNORECASE,
)
_OBSERVED = re.compile(
    r"\b(?:đã|gây|làm|ảnh hưởng|thiệt hại|vùi lấp|chìm|nhấn|cuốn|sập|tử vong|chết|"
    r"xảy ra|cứu|khắc phục|mất tích|ngập sâu|ngập nặng|sau lũ|cô lập|chia cắt|tràn)\b",
    re.IGNORECASE,
)


def relevant_report(text):
    """Require provincial context near an observation, not just a homonymous commune."""
    for sentence in re.finditer(r"[^.!?;\n]+", text):
        body = sentence.group()
        if (
            _HAZARD.search(body)
            and _OBSERVED.search(body)
            and not hypothetical(body)
            and _LOCAL.search(text[max(sentence.start() - 400, 0) : sentence.end() + 400])
        ):
            return True
    return False
