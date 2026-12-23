"""Check the saved Desk posts and render the entire X section for manual review."""
from __future__ import annotations

import argparse
from pathlib import Path
import re
import unicodedata


FOOTER = "🤖 Hecho con IA · No es asesoría financiera"


def weighted_length(post: str) -> int:
    text = re.sub(r"https?://\S+", "x" * 23, unicodedata.normalize("NFC", post))
    return sum(
        1 if n <= 0x10FF or 0x2000 <= n <= 0x200D or 0x2010 <= n <= 0x201F
        or 0x2032 <= n <= 0x2037 else 2
        for n in map(ord, text)
    )


def render_drafts(text: str) -> str:
    if text.strip() == "Hoy no hay borrador para X.":
        return "---\nX draft: none today."
    posts = [p.strip() for p in re.split(r"(?m)^---[ \t]*$", text)]
    if len(posts) > 3:
        raise ValueError("Expected at most three X posts")
    blocks = ["---", "**X draft (Spanish), review before posting:**"]
    for number, post in enumerate(posts, start=1):
        if not post.endswith("\n" + FOOTER) or post.count(FOOTER) != 1 or "```" in post:
            raise ValueError(f"Check the body, separator and final disclosure of X post {number}")
        length = weighted_length(post)
        if length > 280:
            raise ValueError(f"Shorten X post {number} ({length}/280)")
        blocks.append(f"```text\n{post}\n```")
    return "\n".join(blocks)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("draft", type=Path)
    args = parser.parse_args()
    try:
        print(render_drafts(args.draft.read_text(encoding="utf-8")))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
