# India · Cane satellite feasibility

Identify which cane regions have sufficient satellite observations for analysis. Coverage checks are a prerequisite for comparing vegetation signals.

**Climate and water** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 2 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `earth-search.aws.element84.com`

1. [in_india_cane_satellite_feasibility](extractors/in_india_cane_satellite_feasibility.py) → `IN_INDIA_CANE_SATELLITE_COVERAGE_QA.csv`, `IN_INDIA_CANE_SATELLITE_SCENE_INVENTORY.csv`.

**Implementation guide** — [`build_search_query()`](extractors/in_india_cane_satellite_feasibility.py#L135) · [`validate_inventory()`](extractors/in_india_cane_satellite_feasibility.py#L287) · [`build_coverage_qa()`](extractors/in_india_cane_satellite_feasibility.py#L323) · [`run_pilot()`](extractors/in_india_cane_satellite_feasibility.py#L443) · [`_parse_date()`](extractors/in_india_cane_satellite_feasibility.py#L480)

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/in-india-cane-satellite-feasibility-extractor.git
cd in-india-cane-satellite-feasibility-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

The code does not require an API key. Access remains subject to the source provider’s terms and availability.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `IN_INDIA_CANE_SATELLITE_COVERAGE_QA.csv` | `pilot_site`, `state`, `window_start`, `window_end`, `scene_count`, `unique_observation_days`, `first_observation_date`, `last_observation_date`, `max_scene_gap_days`, `complete_asset_scene_count`, `max_tile_cloud_threshold_pct`, `low_tile_cloud_scene_count`, `low_tile_cloud_complete_scene_count`, `low_tile_cloud_complete_observation_days` and 13 more |
| `IN_INDIA_CANE_SATELLITE_SCENE_INVENTORY.csv` | `pilot_site`, `state`, `center_latitude`, `center_longitude`, `bbox_west`, `bbox_south`, `bbox_east`, `bbox_north`, `geometry_scope`, `window_start`, `window_end`, `observed_at_utc`, `observation_date`, `catalog_item_id` and 31 more |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("IN_INDIA_CANE_SATELLITE_SCENE_INVENTORY.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
