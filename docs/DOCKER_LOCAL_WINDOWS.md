# Run ShopStream for free in Docker on Windows 11 (step by step)

> **Docker or WSL will not run on your PC?** Use GitHub Codespaces instead: the same stack runs in
> your browser with one command. See [CODESPACES.md](CODESPACES.md).

This runs the whole pipeline on your laptop with free, open-source stand-ins for the paid AWS
services. It costs nothing, and it looks and feels like the real setup: an Airflow UI, a Spark
cluster UI, an S3 file browser and a database.

```
 SeaweedFS (S3 API)  ─┐
 "landing" bucket     │
 Frankfurter FX API ──┼─► Spark cluster in Docker: bronze ─► silver ─► gold ─► SeaweedFS "lake" bucket
 PostgreSQL (CRM) ────┘        ▲  (spark-master + spark-worker)
                               │ spark-submit, one task per layer
                         Airflow in Docker
```

| On AWS | Free stand-in here | Open it at |
|---|---|---|
| S3 | **SeaweedFS** (S3-compatible, same `s3a://` code) | http://localhost:8888 (file browser) |
| EMR | **Apache Spark 3.5** master + worker containers | http://localhost:8081 (Spark UI) |
| MWAA / Airflow | **Apache Airflow 3.4** | http://localhost:8080 |
| Snowflake | **PostgreSQL 18** | `docker compose exec postgres psql ...` |
| Frankfurter API | the same free API | (no UI) |

**Why SeaweedFS and not MinIO?** MinIO stopped publishing free Docker images in late 2025 and
archived its open-source repository in 2026. SeaweedFS is Apache-2.0 licensed, still actively
released, and speaks the same S3 API, so the Spark code does not change.

Every command below is for **Windows PowerShell**. Copy each grey block, paste it into PowerShell
(right-click pastes), press Enter, and check the result before moving on. Lines starting with `#`
are comments: pasting them is harmless.

**Time:** about 45 minutes the first time (most of it is downloads). **Money:** $0.
**Your laptop needs:** Windows 11, 16 GB of RAM (8 GB works if you close other apps), about
15 GB of free disk space, and a decent internet connection for a ~3 GB download.

Checked against current versions on 8 December 2026: Airflow `3.4.0`, PySpark/Spark `3.5.10`
(same Spark line as EMR 7.x), SeaweedFS `4.57`, PostgreSQL `18.7`, AWS CLI image `2.43.4`, Java 17 (Temurin).

---

## Contents
1. [Install WSL 2](#part-1-install-wsl-2)
2. [Install Docker Desktop](#part-2-install-docker-desktop)
3. [Give Docker enough memory](#part-3-give-docker-enough-memory)
4. [Get the project](#part-4-get-the-project)
5. [Start everything](#part-5-start-everything)
6. [Open the UIs](#part-6-open-the-uis)
7. [Run the pipeline](#part-7-run-the-pipeline)
8. [See the gold output](#part-8-see-the-gold-output)
9. [Things to try (good interview demos)](#part-9-things-to-try)
10. [Stop, start again, reset](#part-10-stop-start-again-reset)
11. [Troubleshooting](#part-11-troubleshooting)
12. [How this maps to AWS (for interviews)](#part-12-how-this-maps-to-aws)

---

## Part 1: Install WSL 2

Docker Desktop on Windows runs Linux containers inside WSL 2 (a small Linux VM built into Windows).

1. Click Start, type `PowerShell`, right-click **Windows PowerShell** → **Run as administrator**.
2. Run:
```powershell
wsl --install --no-distribution
```
3. **Restart Windows** when it finishes (even if it does not ask).
4. Open a normal PowerShell (not admin) and check:
```powershell
wsl --status
```
You should see `Default Version: 2`. If you see an error about virtualization, see
[Troubleshooting](#part-11-troubleshooting).

## Part 2: Install Docker Desktop

If you already installed Docker Desktop for the AWS guide, skip to the check at the end.

```powershell
winget install -e --id Docker.DockerDesktop
```
Restart Windows if asked. Start **Docker Desktop** from the Start menu, accept the terms, and choose
**Use WSL 2** if it asks (the default). You can skip signing in to Docker.

Wait until the bottom-left of Docker Desktop says **Engine running**, then check in PowerShell:
```powershell
docker --version
docker compose version
docker run --rm hello-world
```
The last command should print `Hello from Docker!`.

## Part 3: Give Docker enough memory

With WSL 2, Docker's memory limit is set in a file called `.wslconfig` in your user folder, not in
Docker Desktop's settings. By default WSL can use half your RAM, which is enough on a 16 GB laptop.
To be safe, set it explicitly.

**16 GB laptop** (recommended):
```powershell
Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]`nmemory=8GB`nswap=4GB"
```
**8 GB laptop** (close Chrome and other heavy apps while the pipeline runs):
```powershell
Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]`nmemory=5GB`nswap=4GB"
```
Then restart WSL and Docker:
```powershell
wsl --shutdown
```
Quit Docker Desktop (right-click the whale icon near the clock → **Quit Docker Desktop**), then start
it again from the Start menu and wait for **Engine running**.

> The whole stack uses about 2.5 GB when idle and about 4 GB while a Spark job runs.

## Part 4: Get the project

Use the **updated** project zip (it has a new `docker` folder). Download `aws-spark-medallion.zip`
from the Claude project files into your **Downloads** folder, then unzip it to `C:\projects`:
```powershell
New-Item -ItemType Directory -Force C:\projects | Out-Null
Expand-Archive -Path "$env:USERPROFILE\Downloads\aws-spark-medallion.zip" -DestinationPath C:\projects -Force
cd C:\projects\aws-spark-medallion
dir docker
```
You should see `docker-compose.yml`, plus the folders `airflow`, `postgres`, `seaweedfs`, `spark`, `storage-init`.

If you unzip somewhere else, use that path in every `cd` below. Avoid OneDrive folders
(like Desktop or Documents when OneDrive backup is on): file sharing with Docker is slower there.

## Part 5: Start everything

```powershell
cd C:\projects\aws-spark-medallion\docker
docker compose up -d --build
```
The first time this builds two images and downloads the rest: **10 to 20 minutes**. Later starts
take about 30 seconds. When it finishes, check:
```powershell
docker compose ps -a
```
You should see these, all `Up` except `storage-init`, which runs once and shows `Exited (0)`:

| Service | What it does |
|---|---|
| `seaweedfs` | the "S3" storage |
| `storage-init` | created the buckets `shopstream-landing` and `shopstream-lake` and uploaded the sample order files, then exited |
| `postgres` | the "Snowflake" CRM database, filled with sample customers and products on first start |
| `spark-master`, `spark-worker` | the Spark cluster (1 worker, 2 cores, 1.5 GB) |
| `airflow` | Airflow scheduler, UI and the Spark client |

See what `storage-init` uploaded:
```powershell
docker compose logs storage-init
```
The end should list `orders/dt=2026-12-04/...`, `dt=2026-12-05` and `dt=2026-12-06`, each with a `_SUCCESS` file.

## Part 6: Open the UIs

Airflow needs about a minute after `up` before its page loads.

| What | Address | What to look at |
|---|---|---|
| **Airflow** | http://localhost:8080 | No login needed. The DAG `shopstream_medallion_docker`. |
| **Spark master** | http://localhost:8081 | 1 worker `ALIVE`. Running and completed applications. |
| **Spark worker** | http://localhost:8082 | Executor logs (`stdout`/`stderr`) per application. |
| **Spark driver** | http://localhost:4040 | Jobs, stages and SQL plans. Only while a layer is running. |
| **SeaweedFS files** | http://localhost:8888/buckets/ | Click into `shopstream-landing` and `shopstream-lake`. |

The Postgres "Snowflake" tables (151 customer rows, 40 product rows):
```powershell
docker compose exec postgres psql -U etl_reader -d shopstream -c "select count(*) from crm.customers" -c "select * from crm.products limit 5"
```

## Part 7: Run the pipeline

The DAG is `wait_for_orders → package_code → bronze → silver → gold`. Each run processes one day,
picked by the run's **logical date** (`{{ ds }}` in the DAG). The sample data has three days, and
they must run **oldest first** because day 2 and day 3 carry late updates to day 1's orders.

Trigger all three from PowerShell (still in the `docker` folder):
```powershell
foreach ($d in "2026-12-04", "2026-12-05", "2026-12-06") {
  docker compose exec airflow airflow dags trigger shopstream_medallion_docker --logical-date "${d}T00:00:00+00:00"
}
```
The DAG has `max_active_runs=1`, so the three runs queue up and run one after another in date order.
Each takes about 1.5 minutes, so all three are done in about 5 minutes.

**Watch it:**
1. Open http://localhost:8080, click **Dags** → `shopstream_medallion_docker`.
2. The grid shows one column per run and one row per task. Green = success, light green = running,
   red = failed. Click a square, then **Logs**, to see the `spark-submit` output.
3. While a layer runs, open http://localhost:8081: under **Running Applications** you will see
   `shopstream-medallion-docker` using the worker (one application per layer, so three per day).
   Click it, then **Application Detail UI** (or open http://localhost:4040) to see jobs and stages.

You can also trigger from the UI: click **Trigger** on the DAG page, set the **Logical date** to
`2026-12-04` (and 00:00), and confirm. Airflow allows **one run per logical date**, so to run a day
again use **Clear** instead (see [Part 9](#part-9-things-to-try)).

Check from PowerShell that all three succeeded:
```powershell
docker compose exec airflow airflow dags list-runs shopstream_medallion_docker -o plain
```
All three rows should say `success`.

## Part 8: See the gold output

Print the gold tables:
```powershell
docker compose exec airflow python /opt/shopstream/scripts/show_gold.py --env docker
```
You should see this daily revenue (the same numbers as the plain local run):
```
+----------+------+-----------+
|order_date|orders|revenue_usd|
+----------+------+-----------+
|2026-12-04|   373|   97782.89|
|2026-12-05|   371|  104081.44|
|2026-12-06|   387|  118722.56|
+----------+------+-----------+
```
followed by top country/channel, top products per category, customer value segments and
quarantined rows by reason.

Browse the files: open http://localhost:8888/buckets/shopstream-lake/ and click into `gold`, then
`agg_daily_sales`. You will see one folder per `order_date=...` with Parquet files inside, exactly
the layout you would see in S3. The other folders are `bronze`, `silver`, `quarantine` and `audit`
(data-quality results as JSON).

> If the FX step fails because the Frankfurter API does not answer (offline, office firewall), run
> with the sample FX files instead: `docker compose down`, then
> `$env:FX_MODE="file"; docker compose up -d`, then trigger again.

## Part 9: Things to try

These make good stories in an interview ("I re-ran a day and proved it was idempotent").

**Re-run a day (idempotency).** Clear day 2 and let it run again:
```powershell
docker compose exec airflow airflow tasks clear shopstream_medallion_docker -s 2026-12-05 -e 2026-12-05 -y
```
When it is green again, run `show_gold.py` again: the numbers are identical. Dynamic partition
overwrite replaces only that day's partitions, so nothing is duplicated.

**Re-run one layer.** In the Airflow grid, click the `gold` square of a run → **Clear** → choose
"Downstream" if offered → confirm. Only gold re-runs.

**Break it on purpose.** Stop the worker and trigger a re-run: the Spark task waits for resources,
which is what happens when an EMR cluster has no capacity. Start it again and the job continues.
```powershell
docker compose stop spark-worker
docker compose exec airflow airflow tasks clear shopstream_medallion_docker -s 2026-12-06 -e 2026-12-06 -y
# watch http://localhost:8081 show the app WAITING, then:
docker compose start spark-worker
```

**Look at the incremental Snowflake pull.** In the `bronze` log of day 1 you will see
`JDBC pushdown query (full load): SELECT * FROM crm.products`. On later days it is the incremental
query with `WHERE UPDATED_AT >= ...`. That is the same pattern the Snowflake connector uses on EMR.

**Query the database like an analyst:**
```powershell
docker compose exec postgres psql -U postgres -d shopstream -c "select customer_id, loyalty_tier, updated_at from crm.customers where customer_id = 'C-00001'"
```
Two rows: the change history that silver collapses to the latest version (SCD type 1).

## Part 10: Stop, start again, reset

From the `docker` folder:

| Task | Command |
|---|---|
| Stop everything (data is kept) | `docker compose down` |
| Start again | `docker compose up -d` |
| See what is running | `docker compose ps -a` |
| Follow Airflow's log | `docker compose logs -f airflow` (Ctrl+C to stop following) |
| **Reset everything** (deletes buckets, database and Airflow history) | `docker compose down -v` then `docker compose up -d` |
| Rebuild images after you change a Dockerfile | `docker compose up -d --build` |
| Free the disk space when you are finished | `docker compose down -v --rmi all` |

You can edit the Python code in `src\` and `jobs\` with any editor: the `airflow` container sees the
project folder live, and the `package_code` task zips the latest code on every run. No rebuild needed.

## Part 11: Troubleshooting

| Problem | Fix |
|---|---|
| `wsl --install` says virtualization is not enabled | Restart into your BIOS/UEFI (often F2, F10 or Del at boot) and enable **Intel VT-x** / **AMD-V (SVM)**. Then run Part 1 again. |
| Docker Desktop stuck on "Engine starting" | Quit it, run `wsl --shutdown`, start it again. Still stuck: Docker Desktop → Troubleshoot (bug icon) → **Restart**. |
| `docker: command not found` / `is not recognized` | Close and reopen PowerShell after installing Docker Desktop. |
| `error during connect` or `cannot find the file specified` | Docker Desktop is not running. Start it and wait for **Engine running**. |
| `Bind for 127.0.0.1:8080 failed: port is already allocated` | Something else uses that port (often the AWS-guide Airflow in `airflow\`). Stop it: `cd ..\airflow; docker compose down; cd ..\docker`. For 5432, stop any local PostgreSQL service. |
| Build fails with `TLS`, `timeout` or `connection reset` | Network hiccup or a company proxy. Run `docker compose up -d --build` again: finished steps are cached. |
| Airflow page does not load | Wait one more minute, then `docker compose logs --tail 50 airflow`. |
| DAG not in the list | `docker compose exec airflow airflow dags list-import-errors` shows why. |
| `wait_for_orders` keeps waiting, then fails | The orders for that date are not in the landing bucket. Use one of the three sample dates, and check `docker compose logs storage-init`. Re-upload with `docker compose run --rm storage-init`. |
| A Spark task fails | Click the red square → **Logs**. The useful part is the Python traceback near the end (search for `Pipeline failed`). |
| `Python in worker has different version` | The two images were built from different files. Rebuild both: `docker compose build --no-cache` then `docker compose up -d`. |
| Spark app stays `WAITING` in the Spark UI | The worker is down or out of memory. `docker compose ps`, then `docker compose restart spark-worker`. |
| `Container ... exited (137)` or the laptop gets very slow | Out of memory. Raise `memory=` in `.wslconfig` (Part 3) or close other apps. |
| `storage-init` shows `Exited (1)` | SeaweedFS was slow to start. Run `docker compose run --rm storage-init`, then `docker compose up -d`. |
| `postgres` tables empty or missing | The seed only runs on a brand-new database. Reset it: `docker compose down`, `docker volume rm shopstream_postgres-data`, `docker compose up -d`. |
| FX step fails (`FX API failed after 4 attempts`) | No internet from Docker. Use sample files: `docker compose down`, `$env:FX_MODE="file"; docker compose up -d`. |
| `/bin/sh^M: bad interpreter` from `storage-init` | Git converted the `.sh` file to Windows line endings. The repo's `.gitattributes` prevents this on a fresh clone; to fix a copy, open `docker\storage-init\load_landing.sh` in VS Code, click `CRLF` in the status bar, choose `LF`, save. |

## Part 12: How this maps to AWS

Say this in interviews: "I built it for AWS, and I also run the same code for free in Docker.
Only the config section changes."

| Concern | Docker (this guide) | AWS (docs/AWS_SETUP_WINDOWS.md) |
|---|---|---|
| Config | `--env docker` section in `conf/pipeline.yaml` | `--env aws` |
| Storage path | `s3a://shopstream-lake/...` with `fs.s3a.endpoint` pointing at SeaweedFS and path-style access | `s3://...` on EMR (EMRFS) |
| Compute | Spark standalone, always on, client mode (driver in the Airflow container) | Transient EMR cluster per run, cluster mode on YARN |
| How Airflow runs Spark | `BashOperator` running `spark-submit` | `EmrAddStepsOperator` + `EmrStepSensor` |
| Code shipping | `package_code` task zips `src/medallion` for `--py-files` | deploy script uploads the zip to S3 |
| Waiting for data | `S3KeySensor` on `_SUCCESS`, connection with `endpoint_url` | the same sensor on real S3 |
| Master data | PostgreSQL via Spark's JDBC source, query pushdown | Snowflake Spark connector, query pushdown, creds from Secrets Manager |
| Secrets | demo passwords in `docker-compose.yml` (local only) | AWS Secrets Manager, IAM roles |

Why `BashOperator` and not `SparkSubmitOperator`? The Spark provider release that still targets
Spark 3.5 (5.x) does not import on Airflow 3.4, and provider 6.x requires Spark 4. Since
`SparkSubmitOperator` only builds and runs a `spark-submit` command, calling it directly is
equivalent and easier to read.

Gotchas worth mentioning (all handled in this setup):
- **Python versions must match** between the driver (Airflow image) and the executors (Spark image).
  Both images pin Python 3.11 and PySpark 3.5.10.
- **`spark.driver.host`**: in client mode executors connect back to the driver, so the Airflow
  container has a fixed hostname (`airflow`) that the DAG passes to Spark.
- **hadoop-aws must match Spark's Hadoop version** (3.3.4 for Spark 3.5), together with the AWS SDK
  bundle it was built against (1.12.262).
- **Airflow 3 allows one run per logical date**: re-runs are done by clearing, not re-triggering.
