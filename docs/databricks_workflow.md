# Databricks and Delta Lake workflow

[Return to README](../README.md)

The completed cloud workflow transfers a bounded, validated local snapshot. It is not connected to a live broker. The executed notebook is `databricks/project15_medallion_cloud_executed.ipynb`; keep this accepted artifact unchanged. The unexecuted teaching notebook `databricks/project15_medallion_cloud.ipynb` documents the original workflow and may require the execution corrections described below when used for a new experiment.

## Procedure in an isolated new experiment

1. Complete and verify the local historical scenario pipeline and freeze its policy. Execute `python -u python/databricks_snapshot_export.py` in the configured project environment. Preserve accepted exports; do not overwrite them for a new experiment.
2. Inspect the local export report and `snapshot_manifest.csv` in `output/databricks_upload/<run-id>/`. The three typed CSVs include per-row SHA-256 digests. Binary fields are transferred losslessly using Base64; financial integers and timestamps are canonicalized.
3. In an available Databricks workspace, create a dedicated writable Unity Catalog volume and upload the three CSVs and snapshot manifest. Use a new catalog/schema/table prefix or isolated workspace for another experiment. Configure paths and identifiers in a copy of the teaching notebook, not the accepted executed artifact. Verify current workspace permissions and cost constraints before any cloud action.
4. Run the notebook sequentially. Recreate typed Bronze/Silver/Gold tables, validate rowset fingerprints and independently aggregate Silver to compare Gold. The accepted run contained 14,937 Bronze, 14,934 Silver and 6,980 Gold rows (36,851 layer records, not distinct transactions).
5. Demonstrate Delta MERGE, time travel and a rejected constraint violation in the separate teaching table. Concurrent automatic OPTIMIZE can increment the table version without altering business rows: inspect operation history and compare exact records rather than assuming the version cannot change after a failed write. Do not treat OPTIMIZE as a failed constraint.
6. Export the fully executed notebook, inspect outputs and reconcile its hash. The accepted notebook has six code cells, nine outputs and zero errors. Preserve both the saved evidence and local source CSVs.

## Accepted rowset SHA-256

| Layer | Hash |
|---|---|
| Bronze | `977b95edf885440ca1c4cbc7d5fbc0168ba4f36783bbbddf9aeb10970b077a15` |
| Silver | `2f7642bfce4e6a66540b56e6de4ca5f7b349c8db12e8dbcef06da91e566c4066` |
| Gold | `088e0c210a9c111919c6e4f72cbc74d741b3031b6eb93659e595bca92912a05c` |

The final integrated verifier independently rehashes the actual transferred CSV rows and matching Parquet rows and compares the saved cloud evidence. This is not a fresh cloud execution. AWS S3 was intentionally omitted. No cloud service or new billable resource is required to review saved results.
