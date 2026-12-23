import pytest

from scripts.render_x_drafts import FOOTER, render_drafts, weighted_length


def test_preserves_all_three_complete_posts():
    posts = [f"Noticia {n}.\nhttps://example.org/{n}\n{FOOTER}" for n in range(3)]
    section = render_drafts("\n---\n".join(posts) + "\n")
    assert section.count("```text") == 3
    for post in posts:
        assert f"```text\n{post}\n```" in section
    assert section.endswith(FOOTER + "\n```")
    assert render_drafts("Hoy no hay borrador para X.\n") == "---\nX draft: none today."


def test_limit_includes_urls_and_disclosure():
    assert weighted_length("🤖 • á https://example.org/long/path") == 31
    suffix = f"\nhttps://example.org/post\n{FOOTER}"
    post = "a" * (280 - weighted_length(suffix)) + suffix
    assert post in render_drafts(post)
    with pytest.raises(ValueError, match="281/280"):
        render_drafts("a" + post)


def test_partial_last_post_or_missing_separator_rejects_entire_section():
    post = f"Noticia.\n{FOOTER}"
    for value in ("", post + "\n---\nSi cumplen", post + "\n" + post,
                  "\n---\n".join([post] * 4)):
        with pytest.raises(ValueError):
            render_drafts(value)
