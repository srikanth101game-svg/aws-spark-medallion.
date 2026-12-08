# Run ShopStream in your browser with GitHub Codespaces (click by click)

GitHub Codespaces gives you a Linux computer in the cloud with VS Code in your browser. This
project's `.devcontainer/` folder sets it up for you with Python 3.11, Java 17 and Docker, so the whole
free stack runs there: SeaweedFS (stands in for S3), Spark (for EMR), PostgreSQL (for Snowflake) and
Airflow. Nothing is installed on your own computer, so it works on any Windows version.

**Cost:** free within your monthly GitHub allowance. A free personal account includes 120 core-hours
and 15 GB of storage a month. This project uses a 4-core machine, so that is about **30 hours of
running time a month**. Time only counts while the codespace is running, which is why
[Part 5](#part-5-stop-the-codespace-important) matters.

## Contents

1. [Create the codespace](#part-1-create-the-codespace)
2. [Run the whole pipeline with one command](#part-2-run-the-whole-pipeline-with-one-command)
3. [Open the web pages (Airflow, Spark, S3 files)](#part-3-open-the-web-pages)
4. [Things to try](#part-4-things-to-try)
5. [Stop the codespace (important)](#part-5-stop-the-codespace-important)
6. [Come back later, or delete it](#part-6-come-back-later-or-delete-it)
7. [Troubleshooting](#part-7-troubleshooting)

## Part 1: Create the codespace

1. Sign in to GitHub in your browser.
2. Open the repository page and click the **Open in GitHub Codespaces** button at the top of the README.
   (Or: click the green **Code** button → **Codespaces** tab → **...** → **New with options**.)
3. On the "Create codespace" page:
   - **Branch:** `main`
   - **Machine type:** choose **4-core, 16 GB RAM**. (2-core / 8 GB is too small for Spark plus Airflow.)
   - Click **Create codespace**.
4. Wait 3 to 5 minutes. A VS Code editor opens in the browser. In the bottom-right corner you may see
   "Setting up your codespace" or "Running postCreateCommand": let it finish. It installs PySpark for
   the plain local mode.
5. You know it is ready when the **TERMINAL** panel at the bottom shows a prompt like
   `@srikanth101game-svg ➜ /workspaces/... (main) $`.
   If you do not see a terminal, press **Ctrl + `** (the key above Tab), or use the menu
   ☰ → **Terminal** → **New Terminal**.

## Part 2: Run the whole pipeline with one command

Click in the terminal, type this and press **Enter**:

```bash
make demo
```

What happens (you can watch it scroll):

| Step | Time |
|---|---|
| Builds the Spark and Airflow images and downloads the others | about 10 minutes the first time, 30 seconds later |
| Starts SeaweedFS, uploads the sample orders to the `shopstream-landing` bucket, starts Postgres, Spark and Airflow | 1 to 2 minutes |
| Triggers the Airflow DAG for 2026-12-04, -05 and -06, oldest first | instant |
| Each day runs `wait_for_orders → package_code → bronze → silver → gold` | about 1.5 minutes a day |
| Prints the gold tables | instant |

It ends with tables like this one, and the line `Done.`:

```
Daily revenue (USD)
+----------+------+-----------+
|order_date|orders|revenue_usd|
+----------+------+-----------+
|2026-12-04|   373|   97782.89|
|2026-12-05|   371|  104081.44|
|2026-12-06|   387|  118722.56|
+----------+------+-----------+
```

followed by top country/channel, top 3 products per category, customer value segments and the
quarantined (rejected) rows by reason.

## Part 3: Open the web pages

1. At the bottom of the editor, next to **TERMINAL**, click the **PORTS** tab.
2. You will see these rows. Hover over the **Forwarded Address** of a row and click the **globe icon**
   (Open in Browser):

| Port | Label | What to look at |
|---|---|---|
| **8080** | Airflow | No login. Click **Dags** → `shopstream_medallion_docker`. The grid has one column per day and one row per task. Click a square, then **Logs**, to see the `spark-submit` output. |
| **8081** | Spark master | 1 worker `ALIVE`, and the completed applications (one per layer per day). |
| **8888** | SeaweedFS (S3 files) | The page opens empty: add **`/buckets/`** to the end of the address and press Enter. Click `shopstream-lake` → `gold` → `agg_daily_sales` to see the `order_date=...` folders with Parquet files, exactly as they would look in S3. |

The ports are private: only you, signed in to GitHub, can open them.

Tip: you can start the pages before the jobs finish and watch the Airflow grid turn green live.

## Part 4: Things to try

These make good interview stories. Type them in the terminal.

| Command | What it shows |
|---|---|
| `make rerun DAY=2026-12-05` | Re-runs day 2. When it is green again in Airflow, `make gold` shows **identical** numbers: the jobs are idempotent (dynamic partition overwrite). |
| `make gold` | Prints the gold tables again. |
| `make test` | Runs the unit tests on the transformations. |
| `make run` | Runs the same pipeline with plain local Spark, no Docker, output in `_local_lake/`. |
| `docker compose -f docker/docker-compose.yml ps -a` | Lists the containers (all `Up`, except `storage-init` which shows `Exited (0)`). |
| `docker compose -f docker/docker-compose.yml exec postgres psql -U postgres -d shopstream -c "select * from crm.customers where customer_id = 'C-00001'"` | The "Snowflake" change history that silver collapses to one row per customer. |

You can edit the code in `src/` and `jobs/` in the editor. The next Airflow run picks up the change
automatically (the `package_code` task zips the latest code each run).

For more ideas (stopping the Spark worker on purpose, the incremental Snowflake pull), see Part 9 of
[DOCKER_LOCAL_WINDOWS.md](DOCKER_LOCAL_WINDOWS.md#part-9-things-to-try). The commands are the same;
run them from the `docker` folder (`cd docker` first).

## Part 5: Stop the codespace (important)

A running codespace uses your free hours even if you close the browser tab, until it times out
after 30 minutes of inactivity (GitHub's default). Stop it yourself when you finish:

1. Optional: in the terminal type `make down` to stop the containers cleanly (your data is kept).
2. Stop the codespace, in either of these ways:
   - In the editor: click the blue **Codespaces** button in the **bottom-left** corner →
     **Stop Current Codespace**.
   - Or go to **https://github.com/codespaces**, find this codespace, click **...** → **Stop codespace**.
3. On https://github.com/codespaces it should now say **Stopped** (not "Active").

A stopped codespace uses no running hours. It still counts toward the 15 GB storage allowance
(this one is several GB because of the Docker images), so delete it when you will not need it for a while.

Check how much you have used: GitHub → your profile picture → **Settings** → **Billing and licensing**
→ **Usage**, and filter by Codespaces.

## Part 6: Come back later, or delete it

- **Come back:** go to https://github.com/codespaces and click the codespace name. It starts in about a
  minute with everything as you left it. Type `make demo` again: the images are already built, so the
  stack is up in about 30 seconds. The three days already ran, so it only prints the gold tables
  (it tells you how to re-run a day).
- **Start from scratch:** `make reset` deletes the buckets, database and Airflow history; then `make demo`.
- **Delete it:** https://github.com/codespaces → **...** → **Delete**. Nothing in the repository is lost;
  only uncommitted changes in that codespace are. GitHub also deletes codespaces that stay stopped for
  30 days by default.

## Part 7: Troubleshooting

| Problem | Fix |
|---|---|
| The 4-core machine is not offered | Your account may limit machine types. Try **New with options** from the **Code** button. If only 2-core is allowed, the stack may run out of memory; use plain local mode instead: `make run`. |
| `make: command not found` or `docker: command not found` | The codespace was not created from this repository's dev container. Delete it and create a new one from the button in the README. |
| `make demo` stops with "A run failed" | Open Airflow (port 8080), click the red square, then **Logs**. Most often the FX API did not answer: run `make down`, then `FX_MODE=file make demo` to use the sample FX files. Then `make rerun DAY=<the failed day>`. |
| Airflow page says "502" or does not load | Airflow needs about a minute after start. Wait and refresh. |
| A link inside the Spark UI does not open | Spark builds links with `localhost:8082` and similar. Open that port from the **PORTS** tab instead (click **Add Port** and type the number if it is not listed). |
| The codespace feels slow or a job hangs | `docker stats --no-stream` shows memory per container. On a 16 GB machine the stack uses about 5 GB. |
| "You have used your included usage" email | Stop the codespace (Part 5). The allowance resets every month. |
