# Source verification

The input is Kaggle's arXiv metadata snapshot, version 313, released on 2026-11-21. Its metadata license is CC0. [Kaggle dataset](https://www.kaggle.com/datasets/Cornell-University/arxiv) · [arXiv metadata license](https://info.arxiv.org/help/license/index.html#metadata-license)

## File identity

| Property | Value |
| --- | --- |
| Git LFS archive | `data/archive.zip` |
| Archive bytes | 1,898,951,069 |
| Archive SHA-256 | `f4e26730c2405cf748680ae1e2a50cc6e5c67d321e52b679dc3130865e202590` |
| Filename | `arxiv-metadata-oai-snapshot.json` |
| Format | JSON Lines, one object per line |
| Uncompressed bytes | 5,727,486,423 |
| JSON records | 3,261,651 |
| CRC32 | `ee97b98a`, matching the Kaggle ZIP member |
| Latest first submission | 2026-11-19 |
| Latest metadata update | 2026-11-20 |

The local stream scan parsed every line as a JSON object. The source has 14 fields. The Bronze schema is defined in `01_bronze.py`, with nested arrays for `authors_parsed` and `versions`.

## Findings that affect Silver

- Every record has a first version date. Use the `v1` date to measure submission trends and retain `update_date` for metadata provenance. The 2026 count of 338,771 covers first submissions through November 19.
- The Spark profile found 3,261,651 distinct and populated IDs and complete titles, abstracts, parsed author lists and category text.
- The nested author lists contain 15,563,712 author positions. Splitting the space-delimited categories yields 5,662,455 paper/category assignments. The Silver run retained all of them and verified their keys and links to papers.
- `journal-ref` is populated in 976,908 records and in 22,208 of the 2026 first submissions. Citation counts and references require a separate source.
