# The blog

Posts are published at `https://ibexlang.org/blog/<slug>/`. The menu of the site
links to the list of all posts, `https://ibexlang.org/blog/`.

To write a post, create `docs/blog/<slug>/index.md`:

````markdown
---
title: Name the clock
date: 2026-12-26
description: One sentence, shown under the title, in the list and in link previews.
draft: true
---

Markdown, with tables. Code marked `ibex` is coloured as on the rest of the site:

```ibex
trades[filter price > 10, select { symbol, price }];
```

![A chart](chart.svg)
````

Put images next to `index.md`. Link to the documentation as
`../../reference.html`.

A post with `draft: true` is not published, but its source is public in the
repository. Remove the line to publish the post on the next push to `main`.

To see the result, drafts included:

```sh
uv run docs/blog/build.py --drafts
python3 -m http.server -d docs   # http://localhost:8000/blog/
```

The generated HTML is not committed: the Pages workflow runs `build.py`. Without
it, the menu's Blog link leads nowhere in a local copy of the site.
