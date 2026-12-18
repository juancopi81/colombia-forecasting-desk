"""Preserve suspect congressional PDFs and render evidence for a human or agent to read."""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import re

import pdfplumber


def review_reason(content: bytes, text: str, *, parsed: bool) -> str | None:
    # Superimposed text layers can produce plausible identifiers belonging to
    # a much older bill. Look for doubled words such as SSEENNAADDOO.
    if re.search(r"(?:(?:([A-ZÁÉÍÓÚÑ])\1)){5,}", text[:3000].upper()):
        return "Overlapping text in the Gaceta header"
    if not parsed:
        return "No usable Gaceta project or title text"
    # A searchable cover can hide an image-only body with running page headers.
    if b"/Image" in content:
        try:
            with pdfplumber.open(io.BytesIO(content)) as pdf:
                for page in pdf.pages[:3]:
                    if len(page.chars) < 150 and sum(
                        image["width"] * image["height"] for image in page.images
                    ) > page.width * page.height / 2:
                        return "Scanned Gaceta body with little searchable text"
        except Exception:
            # A failed secondary probe cannot certify a document as readable.
            return "Could not check the Gaceta page layout"
    return None


def render_pages(pdf_path: Path, pages: tuple[int, ...] = ()) -> dict:
    """Render the cover and signature page, or explicit one-based pages, offline."""
    with pdfplumber.open(pdf_path) as pdf:
        count = len(pdf.pages)
        selected = sorted(set(pages or (1, count)))
        if len(selected) > 6 or not all(1 <= n <= count for n in selected):
            raise ValueError(f"Select up to six pages between 1 and {count}")
        images = []
        for number in selected:
            page = pdf.pages[number - 1]
            target = pdf_path.with_name(f"{pdf_path.stem}-p{number}.png")
            scale = 1800 / max(page.width, page.height)
            page.to_image(resolution=72 * scale).original.save(target)
            images.append(target.name)
    return {"page_count": count, "images": images}


def save_visual_review(
    content: bytes, *, run_dir: Path | None, url: str, fetched_at: str, reason: str,
) -> dict:
    """Keep the original and page previews separate from verified text evidence."""
    digest = hashlib.sha256(content).hexdigest()
    review = {"reason": reason, "sha256": digest}
    if run_dir is None:
        return review
    folder = run_dir / "sources" / "gacetas" / digest
    path = folder / "source.pdf"
    try:
        folder.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        review["pdf"] = path.relative_to(run_dir).as_posix()
        receipt = {
            "url": url, "fetched_at": fetched_at, "sha256": digest,
            "artifact": str(path.resolve()),
        }
        (folder / "receipts.json").write_text(
            json.dumps({"sources": [receipt]}, indent=2) + "\n", encoding="utf-8"
        )
        review.update(render_pages(path))
    except Exception as exc:
        # Keep the lead visible and continue the remaining editions.
        review["error"] = f"{type(exc).__name__}: {exc}"
    return review
