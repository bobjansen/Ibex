# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen

"""Run with Python 3 and pandoc after editing deferred-panics.md."""
from pathlib import Path
import re
import subprocess

engine = Path(__file__).resolve().parent
docs = engine.parent
source = engine / "deferred-panics.md"
article = subprocess.check_output(
    ["pandoc", "-f", "gfm", "-t", "html5", "--no-highlight", "--wrap=none", source],
    text=True,
)
article = article.replace('href="../../', 'href="https://github.com/bobjansen/Ibex/blob/main/')
article = article.replace('<table>', '<div class="pg-table-wrap"><table class="repl-table matrix">')
article = article.replace('</table>', '</table></div>')
header, *sections = article.split('<h2 ')
site = (docs / 'docs.html').read_text()
shell = site.split('    <aside')[0].replace('Ibex | Documentation', 'Ibex | Deferred panics')
shell = re.sub(r'<meta name="description".*?/>',
               '<meta name="description" content="How Ibex propagates deferred panics through table operations." />', shell)
links = ''.join(f'        <a href="#{anchor}">{title}</a>\n'
                for anchor, title in re.findall(r'<h2 id="([^"]+)">(.*?)</h2>', article))
body = ''.join(f'<section>\n<h2 {section}</section>\n' for section in sections)
(docs / "deferred-panics.html").write_text(f'''{shell}    <!-- Generated from engine/deferred-panics.md by engine/render-panics.py -->
    <aside class="docs-sidebar" aria-label="Article navigation">
      <a class="docs-overview" href="./docs.html">Documentation</a>
      <nav class="docs-tree">
        <p>Deferred panics</p>
{links}      </nav>
    </aside>
    <article class="docs-content">
      <header class="docs-header">
        <p class="eyebrow">Engine design</p>
{header}      </header>
{body}    </article>
  </div>
</main>
<script src="./code-copy.js" defer></script>
</body>
</html>
''')
