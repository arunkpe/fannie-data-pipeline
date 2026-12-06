# Validation

Nine offline synthetic tests passed on December 5, 2026. They cover import safety without credentials, missing-credential rejection, reuse of valid archives, corrupt ZIP rejection, redaction of signed URLs in errors, panel grouping/sorting/gap counts, duplicate-month rejection, reappearing-ID rejection and schema-width enforcement. No live API download or full historical-archive conversion was run.

The monthly parser derives from the existing Cetus script. Release changes parameterize paths. The downloader derives from the existing two-hop authentication/download flow; changes require explicit CLI years/output, move secret lookup and directory creation out of import time, allow a token-endpoint override and avoid printing signed download URLs. Source and release hashes are recorded separately.
