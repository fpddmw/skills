---
name: scientific-report-search
description: Search the connected TianGong report collection for institutional, industry, environmental management and policy evidence relevant to the research question.
---

# Report evidence

Use the report collection when the research needs report-source evidence.
Search from the research working directory:

```bash
/usr/bin/python3 tools/library.py search '{"query":"your policy or industry question","source":"report","count":5}'
```

This source searches reports; papers and patents have separate source skills.
The client accepts query, source, and count (1–20). Use further queries to refine
the topic or institution; it does not expose raw provider metadata filters.
Keep the issuing organization, date, geographic scope and source pointer when
the returned evidence provides them. Consider how definitions and institutional
perspective affect a comparison. Read available public source text using
scientific-fulltext-reading. Report a connection failure using tools/usage.txt;
your collaborator can repair it while you pursue other useful research.
