# Pipeline execution and operations runbook

[Return to README](../README.md)

## 1. Existing verified Windows environment

Use the original project root, the existing `.venv`, Ubuntu-24.04 under WSL and the frozen Compose and lock files. The commands below assume the terminal is in the project root. No additional dependencies are needed for the accepted environment. A fresh machine must independently provision compatible Python, WSL, native Docker, Kafka/Spark images, connector cache, local runtime configuration and prerequisite evidence. Do not assume a clone is immediately runnable: some local runtime configuration and native volumes are deliberately not public. Verify the dependency lock and native imports before new work. Review `.env.example` and verified Compose requirements; supply local configuration only, never commit `.env` or credentials. The verified images are `apache/kafka:4.1.2` and `spark:4.0.4-scala2.13-java17-python3-ubuntu`. Use the frozen Compose, not the starter scaffold.

Open PowerShell and navigate to your actual project directory. For manual operations you may temporarily enable script execution only for the current terminal and activate the existing environment:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
python -m pip check
```

Alternatively invoke `.\.venv\Scripts\python.exe` directly. Do not change Smart App Control, Defender or machine-wide execution policy.

## 2. Everyday demonstration

Create a local Windows shortcut using the trusted existing Python interpreter: target `"<absolute-project-root>\.venv\Scripts\python.exe" -u "<absolute-project-root>\python\dashboard_launcher.py"`; Start in `<absolute-project-root>`. Double-click it. Port 8501 must be free; a previous run must be successfully stopped and drained. The launcher opens the browser and prepares the producer. Start, Pause, Resume, Stop & drain, Restart new demonstration and Close launcher are browser controls. Pause may allow in-flight acknowledged messages to drain before counts stabilize. Restart creates a new identity and starts the new feed automatically once prepared. Stop preserves the prior result. Do not start another producer concurrently. If the BAT wrapper triggers a security warning, do not override it. A reviewed local shortcut was verified on the original machine.

Use `python -u python/continuous_final_qa.py` on the current completed run before restarting if you need a new observation-specific QA report. The demo verifier requires multiple observations and a visible alert before a subsequent snapshot; short runs may not meet this evidence requirement. Existing accepted 447- and 339-event runs remain separate. Review `output/launcher/logs/` if startup fails. Never delete checkpoint state or an unfinished run to force the launcher to start.

## 3. Manual service startup and verification

In a separate Windows PowerShell window, run `wsl -d Ubuntu-24.04`. Inside Ubuntu navigate to the matching `/mnt/c/...` project directory, verify it with `pwd`, then:

```bash
sudo systemctl is-active --quiet docker || sudo systemctl start docker
sudo docker compose up -d kafka
sudo docker compose ps
sudo docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic sales-events
```

The existing topic must have two partitions and replication factor one. On an isolated new broker only, if it is absent, create it explicitly with `kafka-topics.sh --create --topic sales-events --partitions 2 --replication-factor 1` using the same container invocation and bootstrap server. Verify metadata, not merely TCP connectivity. Do not recreate a topic containing accepted evidence.

For manual Streamlit use, in Windows PowerShell run `python -m streamlit run app.py --server.address 127.0.0.1 --server.port 8501`. Stop it before launching the supervisor. Do not run the supervisor and manual producer concurrently.

## 4. Historical scenario reproduction (isolated workspace only)

The accepted project is frozen and refuses repeated publication. Never run the following generation steps against its existing pointers or accepted output paths. For a new experiment use a separate project copy and isolated broker/native volumes, with independently configured Compose project name and port mappings (or stop the original broker first). The original code assumes host port 9092; changing ports requires deliberate configuration and source-contract review. Copy the immutable synthetic source, not the accepted runtime outputs. Reproduce environment preflight and source audit/freeze and prerequisite baseline checks first; the scenario scripts require these reports. New run identities and report hashes will differ. The acceptance-specific final verifier is not valid for those new IDs without a reviewed new evidence contract.

In Windows PowerShell, run `python -u python/anomaly_evaluation.py --stage develop`, then `--stage heldout` with the same script. Confirm the policy and intervention manifest are frozen. Execute `python -u python/scenario_publish.py --stage 1 --rate 20`. In Ubuntu, use the following Spark command, substituting only the stage argument as required:

```bash
sudo docker compose run --rm --no-deps -T -e TZ=UTC \
  --entrypoint /opt/spark/bin/spark-submit spark \
  --master 'local[2]' --driver-memory 768m \
  --conf spark.sql.shuffle.partitions=2 --conf spark.sql.session.timeZone=UTC \
  --conf spark.ui.enabled=false --conf spark.jars.ivy=/tmp/spark-ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4 \
  /project/python/scenario_stream.py --stage 1
```

After stage 1 is verified, Windows publishes stage 2 using `python -u python/scenario_publish.py --stage 2 --rate 20`. Run the Spark command with `--stage 2`, preserving native checkpoint state, then with `--stage finish` to build the validated layers. Run `python -u python/scenario_final_qa.py` on Windows. Review each stage's receipts, not merely process exit. The scenario publisher is deliberately one-shot per stage. Then export the bounded cloud snapshot with `python -u python/databricks_snapshot_export.py`, following the [cloud workflow](databricks_workflow.md). Use run-specific analytical verification rather than the hardcoded original release QA for newly generated data.

## 5. Saved evidence and notebook

For the accepted release, no new Kafka/Spark/cloud startup is needed: `python -u python/final_integrated_qa.py` checks saved Parquet, raw receipts, cloud rowsets, frozen policy, reports, notebook and all six regression suites. It requires all paths in the accepted manifest, including local-only data and the exact original environment. The notebook is already executed. Open it in VS Code for review. To execute a fresh notebook for a new experiment use an isolated copy; the existing `execute_final_notebook.py` uses the project's installed Jupyter client, ipykernel and nbformat without requiring nbclient. Do not overwrite a hashed accepted notebook if preserving its release fingerprint. The final notebook QA is tied to the accepted source and report identities.

## 6. Graceful shutdown

Stop & drain the active run, verify the completed result, then Close launcher. If a manual Streamlit instance exists, stop it with Ctrl+C. In PowerShell reopen Ubuntu via `wsl -d Ubuntu-24.04`, navigate to the project mount and check `pwd` and `sudo docker compose ps`. If no other project task uses this Kafka service, `sudo docker compose stop kafka` preserves the data volume. Verify status afterward. Do not use `docker compose down -v`, volume prune, checkpoint deletion or WSL unregister. Do not terminate unrelated workloads. Leaving native volumes intact preserves recovery evidence. Cloud notebook and table evidence remain separate.
