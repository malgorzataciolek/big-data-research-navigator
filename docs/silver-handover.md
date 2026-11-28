# arXiv v313 Silver handover

Run `notebooks/03_silver_and_quality.py` on Databricks Serverless, using the same **Project catalog** as Bronze. The notebook reads `bronze.raw_arxiv_papers_v313`, validates the input, then replaces the three managed Delta tables in `silver`. Use the tables after the final `Silver quality checks passed` message. If a run is interrupted, rerun the notebook against the same Bronze snapshot before handing off the tables.

## `silver.papers`

One row per arXiv paper. The logical key is `paper_id`. Expect 3,261,651 rows.

| Column | Type | Meaning |
| --- | --- | --- |
| `paper_id` | STRING | Source arXiv ID. |
| `title` | STRING | Paper title with surrounding whitespace trimmed. |
| `abstract_original` | STRING | Source abstract, preserved as text for text mining. |
| `first_submitted_at` | TIMESTAMP | Creation time of the `v1` version. Parsed in UTC. |
| `first_submission_date` | DATE | UTC calendar date of the first submission. |
| `first_submission_year` | INT | Year of the first submission. |
| `metadata_updated_on` | DATE | Source metadata update date. Unparseable values become `NULL`. |
| `doi` | STRING | DOI supplied by the source. Missing or blank values become `NULL`. |
| `journal_ref` | STRING | Source journal reference as free text. Missing or blank values become `NULL`. |
| `dataset_version` | INT | Kaggle snapshot version, 313. |

## `silver.paper_authors`

One row per position in the source authors list. The logical key is `(paper_id, author_position)`. Expect 15,563,712 rows. Join to `papers` by `paper_id`.

| Column | Type | Meaning |
| --- | --- | --- |
| `paper_id` | STRING | ID of the paper. |
| `author_position` | INT | Source list position, starting at 1. |
| `family_name`, `given_name`, `suffix` | STRING | First three source components, trimmed. Blank and absent components become `NULL`. |
| `source_author_parts` | ARRAY&lt;STRING&gt; | Original parsed components, including any additional components. |

Names can be shared by different people. This table models authorship positions using the source lists.

## `silver.paper_categories`

One row per distinct `(paper_id, category_code)`, which is the logical key. `paper_id` and `category_code` are strings. The source has 5,662,455 assignments before removing repeats within papers. The notebook reports the exact saved count. Join to `papers` by `paper_id`.

## Text mining example

Select documents from `papers`. To filter by category, use a semi join, which returns each matching paper once. Replace `workspace` if you used a different catalog.

```sql
SELECT p.paper_id, p.title, p.abstract_original
FROM workspace.silver.papers AS p
LEFT SEMI JOIN (
  SELECT paper_id
  FROM workspace.silver.paper_categories
  WHERE category_code = 'cs.LG'
) AS categories ON p.paper_id = categories.paper_id;
```

For trends use `first_submission_date` or `first_submission_year`. The snapshot includes first submissions through 2026-11-19. Compare like periods when a chart includes 2026. The source includes historical first-submission dates, which Silver retains.
