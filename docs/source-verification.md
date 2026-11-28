# Source verification

The input is [Research Papers Dataset](https://www.kaggle.com/datasets/nechbamohammed/research-papers-dataset), Kaggle version 1. The Kaggle description attributes the data to AMiner's DBLP Citation Network V10 and reports the license as `Unknown`. The counts on this page describe the Kaggle CSV.

## File identity

| Property | Value |
| --- | --- |
| Filename | `dblp-v10.csv` |
| Uncompressed bytes | 1,375,586,804 |
| CSV records | 1,000,000, excluding the header |
| Publication years | 1937–2017 |
| Encoding | UTF-8 without BOM |
| CRC32 | `40aca8fe`, matching the Kaggle ZIP member |
| SHA-256 | `60BB7236591ABA3ADAC83F51EF09E15D733D5982C7F1839F3506C8832F1D3289` |

The full file was scanned locally using a streaming CSV parser. Every record had the same eight fields, ordered as `abstract`, `authors`, `n_citation`, `references`, `title`, `venue`, `year`, `id`.

## Findings that affect ingestion

- There are 35 abstracts with embedded line breaks. Enable multiline CSV parsing and verify embedded quotes and column alignment on a sample before loading the snapshot. A single multiline CSV limits parallelism at the source scan, so measure this stage separately from operations on Delta.
- `authors` and `references` contain string representations of lists. Most use Python literal syntax. There are 388 author lists that also parse as JSON. Keep the text in Bronze and validate the parsing rules before building the Silver relations.
- `references` is blank in 124,417 rows and explicitly `[]` in 56,395 rows. Preserve the distinction through parsing. The two blank `authors` fields and the 172,467 blank abstracts are also source observations.
- `id` and `title` are populated in every row. ID uniqueness is a separate profiling check. `venue` is blank in 177,755 rows.
- `year` and `n_citation` parse as integers in every row. The source citation count ranges from 0 to 42,508 and measures citations received. The reference list describes publications cited by the paper.
