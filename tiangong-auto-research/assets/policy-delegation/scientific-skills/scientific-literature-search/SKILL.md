---
name: scientific-literature-search
description: Search the connected TianGong scientific literature collection and Crossref metadata to investigate a research question, find competing explanations, or follow evidence gaps.
---

# Scientific literature

Choose queries and follow-up searches according to your research question.
Search the TianGong SCI collection from the research working directory:

```bash
/usr/bin/python3 tools/library.py search '{"query":"your scientific question","source":"sci","count":5}'
```

The SCI collection contains papers. Select `report` for reports and `patent` for
patents using their source skills. For complementary bibliographic discovery,
the same command with `source: "web"` searches Crossref metadata; this connection
is not a general web search engine. Read promising public HTTPS sources with
the scientific-fulltext-reading skill. A search excerpt is not a full paper.

The available search arguments are query, source, and count (1–20). Refine
queries yourself; unsupported provider filters are not available in this client.
Keep source pointers and distinguish findings, proposed mechanisms and unknowns.
If access fails, use the help command in tools/usage.txt and continue useful
research on other sources while your collaborator repairs the connection.
