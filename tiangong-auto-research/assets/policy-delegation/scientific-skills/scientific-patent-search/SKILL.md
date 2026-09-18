---
name: scientific-patent-search
description: Search the connected TianGong patent collection when technical mechanisms, prior disclosures or technology alternatives are relevant to the research question.
---

# Patent evidence

Choose whether patent evidence is useful for your question. Search from the
research working directory:

```bash
/usr/bin/python3 tools/library.py search '{"query":"your technical mechanism","source":"patent","count":5}'
```

This source searches patents; papers and reports have separate source skills.
The client supports query, source, and count (1–20), rather than raw provider
date or assignee filters. Preserve publication identifiers and dates when
provided. Treat a disclosed mechanism as a disclosure; assess demonstrated
performance using the evidence available. Read public source text using
scientific-fulltext-reading. For a connection failure, send the attempted
action and request ID through the help command in tools/usage.txt.
