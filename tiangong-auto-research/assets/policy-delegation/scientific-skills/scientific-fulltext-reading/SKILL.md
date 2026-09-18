---
name: scientific-fulltext-reading
description: Read available public source fulltext through the connected reading and document parsing service, including supported PDF sources, to inspect methods, evidence and limitations.
---

# Reading sources

Select a public HTTPS source yourself and call from the research working directory:

```bash
/usr/bin/python3 tools/library.py read '{"url":"https://example.org/source.pdf"}'
```

The source service fetches and parses supported sources, reusing available
cached text. Work from its returned text. Retain URLs and available document
identity, distinguish excerpts from fulltext, and flag missing sections that
affect interpretation. Use the original study's methods and uncertainty when
interpreting its conclusions. The reader does not promise a downloadable PDF
artifact or support arbitrary local document uploads.

If text is unavailable or incomplete, follow another public source or send the
source URL, request ID and failure to your collaborator through tools/usage.txt.
The collaborator handles parsing and access repairs. Continue useful research
while the repair is pending.
