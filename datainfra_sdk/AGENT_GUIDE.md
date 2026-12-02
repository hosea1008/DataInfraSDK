## Runtime contract

Install the generated directory with `python -m pip install /path/to/generated/package`. It includes the client, version definition, result column names and types. It runs independently of the generator and the infrastructure repository. Replace the import in the example with the one printed in the generated README.

Open one client per process **after** spawning or forking. A client can be shared by threads. Use the context manager and join workers before closing it. The default limit is four concurrent write connections per client. Set `pool_size` to suit your worker count and the database connection budget. Pass `config=` and `reader_config=` paths or set `DATAINFRA_CONFIG` and `DATAINFRA_READER_CONFIG`. Both configurations must select the same endpoint and database for the requested environment. Keep configuration files private and outside source control. Initialize a new client after a database reset or redeployment.

**All downstream code and agents must write exclusively through the generated SDK methods. Never obtain a writable connection, access private client attributes, use the writer credentials directly, or issue your own SQL writes.** The API controls writes in trusted Python applications. Credential access is controlled by the deployment. For arbitrary queries, use the dedicated read-only connection.

### Database model

One dataset name covers one or more LeRobots. Each registered LeRobot has one row in `public.status` and one in `public.lerobot_episode`. Their shared key is `lerobot_uuid`. Registration supplies the path, episode count and authoritative UUID list. Each episode has one `public.data` row keyed by `episode_uuid`. The pair `(lerobot_path, in_lerobot_episode_id)` is an alternative lookup key. Local episode IDs are domain identifiers; use the stored value when looking up a path. Registered membership should remain stable while workers run.

Each version has a boolean LeRobot flag in `public.status`, a processed marker in `public.data` and a count in the single row of `public.status_statistic`. All three use the exact version key. Result fields have physical names `s_<step>_v_<version>_c_<name>`. Pass only the short logical names to write methods. `version_info.created_data_columns` stores the ordered logical result names as a JSONB array and defaults to an empty array. `version_info` records version definitions and `column_info` records their public result columns. The internal processed marker is maintained by the SDK. A NULL result is valid, including for a successfully processed episode.

### Reading input and running a pipeline

~~~python
from YOUR_GENERATED_MODULE import Client

with Client("test_env") as client:
    for robot in client.ready(["s_upstream_v_1"], dataset_name="my_dataset"):
        if robot["episode_count"] == 0:
            client.submit_empty_lerobot(robot["lerobot_uuid"])
            continue
        for episode in client.pending_episodes(robot["lerobot_uuid"]):
            results = process_episode(robot["lerobot_path"], episode)  # your function
            client.submit(episode, results)
~~~

`ready(prerequisites=(), dataset_name=None, page_size=256)` performs keyset pagination, always requires registration and yields dictionaries with `lerobot_uuid`, `lerobot_path`, `dataset_name`, `episode_count`, and `episodes_uuid_list`. Pass one key or a sequence; all specified flags must be true. Built-in flags include `download_finish` and `register_finish`. Calling `ready()` scans all registered unfinished LeRobots for the bound version. A page is fetched before it is yielded so slow processing holds no read transaction. Rerun discovery for newly eligible work behind the current cursor. A partly completed LeRobot can reappear, including its already processed episodes. Use `pending_episodes(lerobot_uuid)` to resume from the unfinished UUIDs in local episode ID order. Scheduling, sharding, computational retries and external file side effects belong to the caller. Discovery does not reserve a job.

For custom joins, predicates or reading another version's results, use parameterized SQL against the read connection. Example for operating on a selected subset:

~~~python
with client.readonly() as conn, conn.cursor() as cur:
    cur.execute(
        """
        SELECT episode_uuid, lerobot_path, in_lerobot_episode_id
        FROM public.data WHERE dataset_name=%s AND has_body IS TRUE
        ORDER BY episode_uuid LIMIT %s
    """,
        ("my_dataset", 500),
    )
    inputs = cur.fetchall()

for episode_uuid, path, local_id in inputs:
    client.submit((path, local_id), process_external(path, local_id))
~~~

Only selected episodes become processed. A LeRobot stays unfinished while any of its registered episodes have yet to be processed. The same path/local-ID call works when the input comes entirely from disk. For a missing or ambiguous locator the call raises and the transaction rolls back.

### Writing, retries and concurrency

- `submit(locator, results=None)` records the supplied fields and finishes that episode. `submit(locator)` and `submit(locator, {})` record successful processing with no additional fields. Call only after business processing succeeds. Omitted columns keep their stored values. An explicit Python `None` writes SQL NULL. For JSONB, pass a native JSON-serializable value.
- `save_partial(locator, results)` is optional. It checkpoints fields before completion. Later checkpoints can update them. The final `submit` commits any remaining fields and freezes the episode's stored values. No public API sets LeRobot flags or increments counters manually.
- `save_partial_many([(locator, results), ...])` checkpoints a batch in one transaction. It preserves episode and LeRobot completion flags and the statistic, even when saving every episode in a LeRobot. Use this for result backfills. Locators, batching, column scope, frozen-value checks and whole-batch rollback follow the same rules as `submit_many`. For results belonging to two versions, call each version’s client once per batch; each call commits independently.
- `submit_many([(locator, results), ...])` submits one atomic batch. Each locator is a UUID string/UUID object or a tuple of path string and integer local ID. Each episode can occur once per batch. Mix locator forms, output columns and LeRobots in a batch. Use bounded batches (e.g. 100–500 episodes as a starting point) and measure throughput. Most efficient batches group episodes belonging to the same LeRobot. A failed batch rolls back every row.
- Once finished, a retry with any subset of identical stored values succeeds. A different value raises `ValueError` and rolls back; use a new version for changed processing. If the response was lost after commit, resubmit exactly the same payload. Errors from PostgreSQL also propagate. Retry transient connection or transaction errors with bounded backoff, and fix data or definition errors before retrying.
- Concurrent successes for the same LeRobot serialize during their short database transactions. Different LeRobots can progress concurrently. The last successful submission verifies the registered UUID set and episode count, changes the LeRobot flag and increments the statistic in the same transaction. A duplicate callback or process restart cannot count it twice. Inconsistent registration fails the transition. For a registered LeRobot with zero episodes, `submit_empty_lerobot(uuid)` verifies emptiness and applies the same one-time transition.
- Unfinished progress survives process restarts. The database is authoritative; the client caches the immutable version definition and keeps a bounded connection pool. It never relies on an in-process completion counter. The batch resolves episode locators in sets and checks only affected LeRobots.

### Version lifecycle

Create the version in the test environment, apply the same manifest to each target environment and generate once for that manifest. Result types supported by format 1 are text, boolean, integer, bigint, real, double precision, numeric, uuid, timestamp with time zone and jsonb. For each result column, the interactive CLI lists numbered choices with Chinese descriptions, examples and PostgreSQL type names. Select by number. The manifest stores the canonical PostgreSQL type. Version numbers may contain letters, digits, underscores, dots and hyphens. Generated physical identifiers must fit PostgreSQL's 63-byte limit. Result columns are nullable. Names, order, types and descriptions are part of the version definition. Preserve the manifest with the processing code. Reapplying an identical version validates the structure without resetting accumulated progress. Unknown steps, conflicting definitions and incomplete prior schema changes fail explicitly. On Linux, the create CLI reports success after the database commit and manifest export. Input errors, failed SQL statements, rejected commits and export errors leave previously existing files intact. PostgreSQL and the filesystem have separate crash recovery: if the process is killed or the commit acknowledgement is lost, rerun create with the same definition and output directory to reconcile them. Per-environment timestamps record local application time.

### Testing the SDK repository

From the SDK repository, run `python -m unittest discover -s tests -v`. To enable the PostgreSQL integration cases, set `SDK_TEST_ADMIN_CONFIG` and `SDK_TEST_READER_CONFIG` to local connection files for a test cluster. Its administrator must be allowed to create disposable databases and its reader role must already exist. The suite uses only the test cluster, creates two temporary databases for cross-environment checks, and removes them afterward. It exercises all three CLIs, generated clients, concurrent submissions, retries, rollback and zero-output versions.
