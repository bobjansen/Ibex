#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
#
# /// script
# requires-python = ">=3.11"
# dependencies = ["markdown-it-py==3.0.0"]
# ///
"""Build the blog: every docs/blog/<slug>/index.md becomes an index.html beside it.

    uv run docs/blog/build.py            # what the site publishes
    uv run docs/blog/build.py --drafts   # drafts too

See README.md in this directory for how to write a post.
"""

from __future__ import annotations

import argparse
import datetime
import re
import sys
from dataclasses import dataclass
from html import escape
from pathlib import Path

from markdown_it import MarkdownIt

BLOG = Path(__file__).resolve().parent
LEXER = BLOG.parents[1] / "src" / "parser" / "lexer.cpp"
SITE = "https://ibexlang.org/blog/"

FIELDS = {"title", "date", "description", "draft"}


@dataclass
class Post:
    slug: str
    title: str
    date: datetime.date
    description: str
    draft: bool
    body: str


def read_post(source: Path) -> Post:
    slug = source.parent.name
    match = re.match(r"---\n(.*?)\n---\n(.*)", source.read_text(encoding="utf-8"), re.DOTALL)
    if match is None:
        raise ValueError("must start with fields between two `---` lines")
    fields: dict[str, str] = {}
    for line in match[1].splitlines():
        name, colon, value = line.partition(":")
        if not colon or name not in FIELDS or name in fields:
            raise ValueError(f"unexpected line {line!r}; the fields are {', '.join(sorted(FIELDS))}")
        fields[name] = value.strip()
    for name in ("title", "date", "description"):
        if not fields.get(name):
            raise ValueError(f"needs a {name}")
    if fields.get("draft", "false") not in ("true", "false"):
        raise ValueError("draft must be true or false")
    if not re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", slug):
        raise ValueError("the directory name is the address: lowercase words joined by '-'")
    return Post(
        slug=slug,
        title=fields["title"],
        date=datetime.date.fromisoformat(fields["date"]),
        description=fields["description"],
        draft=fields.get("draft") == "true",
        body=match[2],
    )


def ibex_tokens() -> re.Pattern[str]:
    """The parts of Ibex code to colour, with the keywords the lexer has."""
    keywords = re.findall(r'\{"(\w+)", TokenKind::Keyword', LEXER.read_text(encoding="utf-8"))
    if not keywords:
        raise ValueError(f"found no keywords in {LEXER}")
    return re.compile(
        r"(?P<cm>//[^\n]*|/\*.*?\*/)"
        r'|(?P<str>\b(?:date|ts|m|d)?"(?:\\.|[^"\\])*"|"(?:\\.|[^"\\])*")'
        r"|(?P<num>\b\d[\d_]*(?:\.\d+)?(?:[eE][+-]?\d+)?[a-z]*\b)"
        rf"|(?P<kw>\b(?:{'|'.join(keywords)}|true|false|using|namespace)\b"
        # Words that are names everywhere else.
        r"|\bindex(?=\s*\{|\s+\w)|(?<=, )time(?=\s+\w))"
        r"|(?P<fn>\b[A-Za-z_]\w*(?:::\w+)*(?=\())",
        re.DOTALL,
    )


def highlight_ibex(code: str, tokens: re.Pattern[str]) -> str:
    out = []
    end = 0
    for match in tokens.finditer(code):
        out.append(escape(code[end : match.start()]))
        css = "fn-name" if match.lastgroup == "fn" else match.lastgroup
        out.append(f'<span class="{css}">{escape(match[0])}</span>')
        end = match.end()
    out.append(escape(code[end:]))
    return "".join(out)


def page(*, title: str, description: str, path: str, root: str, kind: str, main: str) -> str:
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{escape(title)} | Ibex</title>
  <meta name="description" content="{escape(description)}" />
  <meta property="og:type" content="{kind}" />
  <meta property="og:title" content="{escape(title)}" />
  <meta property="og:description" content="{escape(description)}" />
  <meta property="og:url" content="{SITE}{path}" />
  <link rel="canonical" href="{SITE}{path}" />
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@400;500;700&family=JetBrains+Mono:wght@400;600&display=swap" rel="stylesheet" />
  <link rel="stylesheet" href="{root}styles.css" />
  <script src="{root}code-copy.js" defer></script>
</head>
<body>
<main class="page">
  <nav class="nav">
    <a class="nav-logo" href="{root}index.html">Ibex</a>
    <div class="nav-links">
      <a class="nav-link" href="{root}docs.html">Docs</a>
      <a class="nav-link" href="{root}examples.html">Examples</a>
      <a class="nav-link" href="{root}playground.html">Playground</a>
      <a class="nav-link" href="{root}reference.html">Reference</a>
      <a class="nav-link active" href="{root}blog/index.html">Blog</a>
      <a class="nav-link" href="https://github.com/bobjansen/Ibex" target="_blank" rel="noopener">GitHub &#8599;</a>
    </div>
  </nav>

{main}
  <footer class="footer">
    <span>Ibex &mdash; typed DataFrame pipelines</span>
    <a href="https://github.com/bobjansen/Ibex" target="_blank" rel="noopener">github.com/bobjansen/Ibex &#8599;</a>
  </footer>
</main>
</body>
</html>
"""


def dateline(post: Post) -> str:
    day = f"{post.date.day} {post.date:%B %Y}"
    mark = " &middot; draft" if post.draft else ""
    return f'<p class="eyebrow"><time datetime="{post.date}">{day}</time>{mark}</p>'


def post_page(post: Post, markdown: MarkdownIt) -> str:
    main = f"""  <article class="post">
    {dateline(post)}
    <h1>{escape(post.title)}</h1>
    <p class="lead">{escape(post.description)}</p>
{markdown.render(post.body)}
    <p><a href="../index.html">All posts</a></p>
  </article>
"""
    return page(
        title=post.title,
        description=post.description,
        path=f"{post.slug}/",
        root="../../",
        kind="article",
        main=main,
    )


def list_page(posts: list[Post]) -> str:
    # The menu of every page links here, so the page is there without posts too.
    entries = "    <p>No posts yet.</p>\n" if not posts else "".join(
        f"""    <section>
      {dateline(post)}
      <h2><a href="./{post.slug}/index.html">{escape(post.title)}</a></h2>
      <p>{escape(post.description)}</p>
    </section>
"""
        for post in posts
    )
    return page(
        title="Blog",
        description="Notes on new features in Ibex.",
        path="",
        root="../",
        kind="website",
        main=f'  <div class="post">\n    <h1>Blog</h1>\n{entries}  </div>\n',
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Build the blog.")
    parser.add_argument("--drafts", action="store_true", help="build posts marked `draft: true` too")
    args = parser.parse_args()

    posts = []
    failed = False
    for source in sorted(BLOG.glob("*/index.md")):
        try:
            posts.append(read_post(source))
        except ValueError as error:
            print(f"{source}: {error}", file=sys.stderr)
            failed = True
    if failed:
        return 1

    tokens = ibex_tokens()

    def highlight(code: str, language: str, _attrs: str) -> str:
        return highlight_ibex(code, tokens) if language == "ibex" else escape(code)

    markdown = MarkdownIt("commonmark", {"highlight": highlight}).enable(["table", "strikethrough"])
    shown = []
    for post in sorted(posts, key=lambda post: (post.date, post.slug), reverse=True):
        target = BLOG / post.slug / "index.html"
        if post.draft and not args.drafts:
            target.unlink(missing_ok=True)
            continue
        target.write_text(post_page(post, markdown), encoding="utf-8")
        shown.append(post)
    (BLOG / "index.html").write_text(list_page(shown), encoding="utf-8")
    print(f"{len(shown)} posts built, {len(posts) - len(shown)} drafts left out")
    return 0


if __name__ == "__main__":
    sys.exit(main())
