# Data analysis: agreed rules

## Data scope
- **GH Archive backfill:** 1 March – 31 May 2026 (UTC).
- **Hugging Face:** daily snapshot of the top 10,000 models by downloads, plus models modified in the last 24 hours.

## NiFi filter

| Event type | Actions |
|---|---|
| `PushEvent`, `CreateEvent` | all |
| `IssuesEvent` | `opened`, `closed`, `reopened` |
| `IssueCommentEvent`, `PullRequestReviewCommentEvent` | `created` |
| `PullRequestEvent` | `opened`, `closed`, `merged` |
| `ReleaseEvent` | `published` |

- All other event types are dropped.
- Keywords and matching rules are in `config/model_families.yaml`.
- Keywords are searched in `repo_name`, `ref`, `text_title`, `text_body` and `issue_body`.
- `text_body` and `issue_body` are truncated to 20,000 characters.
- Bots are flagged with `is_bot`, not removed.

## Schemas
JSON Schemas and example records are in `contracts/`.

### GitHub
**`gh-events-filtered`:** `event_id`, `event_type`, `created_at`, `repo_id`, `repo_name`, `actor_login`, `action`, `ref`, `is_default_branch`, `text_title`, `text_body`, `issue_body`, `issue_number`, `labels`, `matched_keywords`, `is_bot`, `ingested_at`, `schema_version`

- `issue_body`: description of the issue or pull request, only for `IssueCommentEvent`.
- `issue_number`: only for issues, `null` for pull requests and comments on them.

### New repositories: `is_default_branch`
GH Archive reports a new repository as the creation of its default branch. NiFi compares two fields of the `CreateEvent` payload and saves the result, because `master_branch` is not part of the schema.

| Event | `is_default_branch` | Meaning in Spark |
|---|---|---|
| `CreateEvent` of a branch, `ref` = `master_branch` | `true` | new repository |
| `CreateEvent` of a branch, `ref` ≠ `master_branch` | `false` | new branch in an existing repository |
| anything else | `null` | not counted |

### Hugging Face
**`hf-models-snapshots`:** `model_id`, `created_at`, `tags`, `likes`, `downloads_30d`, `downloads_all_time`, `snapshot_date`, `ingested_at`, `schema_version`

## Use cases in Spark

| Use case | Level | Calculation | Bots |
|---|---|---|---|
| Problems per model | family and exact model | Families: number of unique problem issues. Exact models: the same number per day of model availability within the data window, for models with at least 10 issues | kept, flagged |
| Problems per weight format | GGUF, safetensors, FP8, NVFP4, ONNX | Number of unique problem issues | kept, flagged |
| Time to adoption | exact model | Days from `created_at` to the first mention in any event, within 30 days, and the number of distinct repositories that mentioned the model in that time. Models without a mention stay in the results with an empty number of days and 0 repositories. Models published from 1 March to 2 May 2026 | excluded |
| Anomalies in new branches and repositories | family | Hourly for families with a median of at least 5 events per hour, daily for the others | excluded |

- A unique issue is a pair of `repo_name` and `issue_number`, pull requests excluded.
