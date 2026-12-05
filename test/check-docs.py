"""Check local references and public MongoDB examples in current Markdown guides."""
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit

root = Path(__file__).resolve().parents[1]
guides = sorted(root.glob("*.md")) + sorted((root / "docs").rglob("*.md"))
anchors = {}
links = []
errors = []
for guide in guides:
    fragments = set()
    anchors[guide] = fragments
    fence = None
    for number, line in enumerate(guide.read_text().splitlines(), 1):
        where = f"{guide.relative_to(root)}:{number}"
        if match := re.match(r"^\s*(`{3,}|~{3,})(.*)$", line):
            marker, language = match.groups()
            if not fence:
                fence = marker, language.strip()
                example = []
            elif marker.startswith(fence[0]) and not language.strip():
                if re.search(r":(?:driver\s+'?mongodb|backend\s+'?mongodb[-_]sql(?:[-_]interface)?)(?=[\s)])",
                             "\n".join(example)):
                    errors.append(f"{where}: use :backend mongodb with :surface sql-interface")
                fence = None
            continue
        if fence:
            if fence[1] in ("elisp", "emacs-lisp"):
                example.append(line)
            continue
        if heading := re.match(r"^#{1,6}\s+(.+?)\s*$", line):
            slug = re.sub(r"[^\w -]", "", heading[1].lower()).replace(" ", "-")
            fragment = slug
            suffix = 0
            while fragment in fragments:
                suffix += 1
                fragment = f"{slug}-{suffix}"
            fragments.add(fragment)
        # Inspect inline Markdown destinations, including image links.
        for match in re.finditer(r"\]\((<[^>]+>|[^\s)]+)\)", line):
            url = urlsplit(match[1].strip("<>"))
            if not url.scheme and not url.netloc:
                path = (guide.parent / unquote(url.path)).resolve() if url.path else guide
                links.append((where, path, unquote(url.fragment)))

for where, path, fragment in links:
    if not path.exists():
        errors.append(f"{where}: missing file {path}")
    elif path in anchors and fragment and fragment not in anchors[path]:
        errors.append(f"{where}: missing heading {path.name}#{fragment}")
if errors:
    sys.exit("\n".join(errors))
print(f"Checked {len(links)} local references in {len(guides)} guides")
