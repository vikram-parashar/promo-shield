# Promo-Shield

Promo abuse detection for a **simulated** food delivery business in Gurgaon, on Databricks Free Edition.

```
simulator -> Lakebase (guard decides) -> 02 capture -> bronze -> 03 silver/gold -> 04 model
                  ^                                                                  |
                  +------------------------ serving.* tables ------------------------+
```

## Files
| File | Purpose |
|---|---|
| config.py | names and settings |
| features.py | one SQL definition of every feature, used live and in gold |
| simulator.py | synthetic users, checkouts, abuse scenarios, live stream |
| lakebase.sql | tables, rules, guard, replay |
| model.py | training, explanations, account risk |
| 01 to 06 | notebooks and the pipeline |
| app.py, queries.py | ops app |
| databricks.yml | pipeline, hourly job (paused), app |

## Setup
1. Create a Lakebase project. Paste host and endpoint name into `config.py` and `app.yaml`.
2. Register the database in Unity Catalog as `promo_shield_db` (or set `CDC_SOURCE = "psycopg"`).
3. Add this folder to your workspace as a Git folder.
4. Run notebook 01 up to step 3.
5. Deploy the bundle (CLI `databricks bundle deploy`, or from the workspace UI).
6. Run notebook 02, then the pipeline, then notebook 04, then 05.
7. Start the app, then run step 5 of notebook 01 to grant it access.

## Tests
`pytest -q tests` needs PostgreSQL server binaries, numpy, pandas and scikit-learn. No Databricks.

## Limits, stated openly
- All data is invented. Model scores say nothing about real fraud.
- Lakehouse features are refreshed hourly at best; the guard computes its own live.
- Change capture does not track deletes. After a re-seed, reset bronze and fully refresh the pipeline.
- "Subsidy withheld" includes false positives.
- Surge features are computed and served but not yet used to price live checkouts.
