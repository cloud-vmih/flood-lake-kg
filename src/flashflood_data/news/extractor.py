"""Boc chu bai bao: uu tien <article>, bo furniture (sidebar, tin lien
quan, widget, comment, quang cao). Tra ve (title, text, scope)."""

from __future__ import annotations

import re
from html.parser import HTMLParser


class TextParser(HTMLParser):
    BLOCK_TAGS = frozenset(
        {
            "p",
            "div",
            "article",
            "section",
            "h1",
            "h2",
            "h3",
            "h4",
            "h5",
            "h6",
            "li",
            "ul",
            "ol",
            "blockquote",
            "figure",
            "figcaption",
            "br",
            "tr",
            "td",
        }
    )
    SKIP_TAGS = ("script", "style", "nav", "header", "footer", "aside", "svg")
    VOID_TAGS = ("br", "img", "meta", "link", "hr", "input", "source", "wbr")
    FURNITURE_RE = re.compile(
        r"sidebar|related|lien-quan|widget|comment|binh-luan|advert|quang-cao|"
        r"banner|popup|weather|thoi-tiet|tien-ich|tag-box|author-box|share|footer-menu|article-relate|ads-item",
        re.IGNORECASE,
    )

    def __init__(self, *, gallery=False) -> None:
        super().__init__()
        self.gallery = gallery
        self.title = ""
        self._in_title = False
        self._title_done = False
        self._stack: list[tuple[str, bool, bool, bool, bool, bool]] = []
        self._chunks: list[str] = []
        self._article_chunks: list[str] = []
        self._main_chunks: list[str] = []

    def _is_furniture(self, attrs: list[tuple[str, str | None]]) -> bool:
        for key, value in attrs:
            if key in ("class", "id") and self.FURNITURE_RE.search(value or ""):
                return True
        return False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in self.BLOCK_TAGS:
            self._boundary()
        if tag == "title" and not self._title_done and not any(f[0] == "svg" for f in self._stack):
            self._in_title = True
        bad = tag in self.SKIP_TAGS or self._is_furniture(attrs)
        values = dict(attrs)
        main = (
            (self.gallery and "photo-detail-img" in (values.get("class") or "").split())
            or values.get("itemprop") == "articleBody"
            or values.get("id") in {"editor-detail", "articleBody"}
            or bool(
                set((values.get("class") or "").split())
                & {
                    "cms-body",
                    "detail-content",
                    "edittor-content",
                    "article__body",
                    "article__sapo",
                    "fck_detail",
                }
            )
        )
        parent_bad = bool(self._stack and self._stack[-1][1])
        # These publishers name the main layout column "sidebar" as well.
        # Only an explicit article-body marker may reopen that layout; a real
        # nav/footer/advertisement exclusion remains inherited.
        layout_classes = {"sidebar-1", "centerSidebar-1"}
        layout = (
            tag not in self.SKIP_TAGS
            and bool(set((values.get("class") or "").split()) & layout_classes)
            and not self._is_furniture(
                [
                    (
                        key,
                        " ".join(
                            token for token in (value or "").split() if token not in layout_classes
                        ),
                    )
                    if key == "class"
                    else (key, value)
                    for key, value in attrs
                ]
            )
        )
        if main and parent_bad and not any(f[4] and not f[5] for f in self._stack):
            parent_bad = False
        if tag not in self.VOID_TAGS:
            self._stack.append((tag, bad or parent_bad, tag == "article", main, bad, layout))

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in self.BLOCK_TAGS:
            self._boundary()

    def handle_endtag(self, tag: str) -> None:
        if tag in self.BLOCK_TAGS:
            self._boundary()
        if tag == "title" and self._in_title:
            self._in_title = False
            self._title_done = True
        for index in range(len(self._stack) - 1, -1, -1):
            if self._stack[index][0] == tag:
                del self._stack[index:]
                break

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title += data
        elif not (self._stack and self._stack[-1][1]):
            # HTML source whitespace does not define paragraph boundaries.
            # Preserve spaces around inline links/bold numbers without creating
            # synthetic newlines that the mention extractor treats as sentences.
            text = re.sub(r"\s+", " ", data)
            if text:
                if any(frame[3] for frame in self._stack):
                    self._main_chunks.append(text)
                if any(frame[2] for frame in self._stack):
                    self._article_chunks.append(text)
                else:
                    self._chunks.append(text)

    def _boundary(self):
        for chunks in (self._chunks, self._article_chunks, self._main_chunks):
            if chunks and chunks[-1] != "\n":
                chunks.append("\n")

    def body(self) -> tuple[str, str]:
        """Tra ve (text, scope): 'article' neu co <article>, khong thi 'fallback'."""
        has_main = any(c.strip() for c in self._main_chunks)
        has_article = any(c.strip() for c in self._article_chunks)
        picks = (
            self._main_chunks if has_main else self._article_chunks if has_article else self._chunks
        )
        scope = "domain_selector" if has_main else "article" if has_article else "fallback"
        text = "\n".join(line.strip() for line in "".join(picks).splitlines() if line.strip())
        return (self.title + "\n" + text).strip(), scope


def extract(html: str) -> dict[str, object]:
    """Boc 1 trang HTML thanh {title, text, text_len, scope}."""
    parser = TextParser()
    parser.feed(html)
    text, scope = parser.body()
    # Only revisit otherwise rejected galleries. Published v6 revisions stay byte-equivalent.
    if len(text) < 200 and "photo-detail-img" in html:
        parser = TextParser(gallery=True)
        parser.feed(html)
        text, scope = parser.body()
    return {
        "title": parser.title.strip()[:150],
        "text": text,
        "text_len": len(text),
        "scope": scope,
    }
