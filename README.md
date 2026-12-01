# ansible-worker

Runs Ansible playbooks on request. The worker takes task requests from an MQTT broker or an HTTP endpoint, runs `ansible-playbook` for each one, and reports progress and the result back to the same place.

Run one worker or several. Over MQTT, the workers in a group share a subscription, so each task runs on exactly one of them.

## Quick start

You need Rust to build, `ansible-playbook` on the worker host, and an MQTT broker. The example below uses a local Mosquitto with its command-line clients.

1. Build the binary. It ends up in `target/release/ansible-worker`.

   ```sh
   cargo build --release
   ```

2. Create a config. The example points at a broker on `localhost:1883` and reads playbooks from `/opt/ansible/playbooks`, which must exist:

   ```sh
   cp config.example.yaml config.yaml
   ```

3. Check the config, then start the worker:

   ```sh
   ./target/release/ansible-worker --config config.yaml --validate
   ./target/release/ansible-worker --config config.yaml
   ```

4. In another terminal, watch the status topic:

   ```sh
   mosquitto_sub -t 'ansible/production/tasks/+/status' -v
   ```

5. Send a task. `site.yml` must exist in the playbook directory:

   ```sh
   mosquitto_pub -t ansible/production/tasks -m '{
     "task_id": "first-run",
     "playbook": "site.yml",
     "inventory": "localhost,",
     "check_mode": true
   }'
   ```

You'll see a `running` status as each Ansible task starts, then one final status with `success` or `failed`.

## How it works

1. The worker subscribes to the tasks topic (MQTT), or polls the tasks endpoint (HTTP).
2. Each request is parsed and put on a bounded queue. When the queue is full, the request is rejected straight away with a `failed` status.
3. One executor takes tasks off the queue and runs them one at a time. Before each run it checks the playbook path and `extra_vars`, runs `git pull` when the request asks for it, and then checks the inventory.
4. While `ansible-playbook` runs, the worker reads its output, counts results (ok, changed, failed, skipped, unreachable) and collects error messages.
5. Status updates go back to the source: `running` while the playbook runs, then exactly one of `success`, `failed`, `timeout` or `cancelled`.

On `Ctrl+C` or `SIGTERM` the worker stops taking new tasks, kills a running playbook, and reports it and every queued task as `cancelled`.

## Security model

Anyone who can send a task can run any playbook in the playbook directory against any host the worker can reach, with the worker's SSH keys and credentials. Treat permission to publish to the tasks topic, or to serve the tasks endpoint, as permission to run your playbooks:

- Restrict publishing to the tasks topic with broker ACLs, and only allow trusted clients to subscribe to the status topics.
- Use TLS for the broker and the HTTP endpoint. MQTT TLS is off by default.
- Run the worker as a dedicated user with only the keys and access its playbooks need.

Within that, the worker limits what a request can do:

- The playbook and inventory a request names must resolve to a path inside the playbook directory. `~`, `$` and `..` are rejected in the inventory, because Ansible expands them after the check and runs executable files it finds in an inventory directory.
- The check covers the path a request names, not what that inventory loads in turn. Symlinks and scripts inside the playbook directory are trusted like the rest of its contents.
- Entries in an inline host list must look like hostnames or IP addresses.
- `extra_vars` may not contain `ansible_*` keys. Extra vars override inventory variables, and settings like `ansible_ssh_common_args` or `ansible_connection` would let a request run commands on the worker itself. Set connection variables in the inventory.
- `extra_vars` keys and values may not contain Jinja2 markers (`{{`, `}}`, `{%`, `%}`, `{#`, `#}`).

Status messages over MQTT are retained, and failed runs include Ansible's error output. Mark tasks that handle secrets with `no_log: true`.

## Task requests

A task request is a JSON object, the same for both transports. Only `task_id`, `playbook` and `inventory` are required:

```json
{
  "task_id": "deploy-2026-001",
  "playbook": "deploy.yml",
  "inventory": "inventories/production",
  "extra_vars": { "version": "1.4.0" },
  "limit": "webservers",
  "tags": ["deploy"],
  "skip_tags": ["debug"],
  "verbosity": 1,
  "check_mode": false,
  "diff_mode": false,
  "forks": 10,
  "timeout": 1800,
  "git_pull": true
}
```

| Field | Type | Default | Effect |
| --- | --- | --- | --- |
| `task_id` | string | required | Identifies the task in every status update |
| `playbook` | string | required | Playbook path, relative to the playbook directory |
| `inventory` | string | required | `-i`; see below |
| `extra_vars` | object | | `-e`, passed as JSON |
| `limit` | string | | `--limit` |
| `tags` | string[] | | `--tags` |
| `skip_tags` | string[] | | `--skip-tags` |
| `verbosity` | integer | `0` | `-v`, `-vv`, and so on |
| `check_mode` | boolean | `false` | `--check` |
| `diff_mode` | boolean | `false` | `--diff` |
| `forks` | integer | | `--forks` |
| `timeout` | integer | `worker.task_timeout` | Seconds before the run is killed and reported as `timeout` |
| `git_pull` | boolean | `false` | Run `git pull` in the playbook directory first |

The inventory is one of two things:

- An inline host list, recognised by the comma: `web01.example.com,web02.example.com,` or `localhost,`. Ranges like `web[01:10]` aren't expanded here; put those in an inventory file.
- A file or directory inside the playbook directory: `hosts.yml` or `inventories/production`. It must exist, so a bare `localhost` without the comma is rejected.

`git_pull` holds a lock, so two tasks never pull at the same time.

Over MQTT, a message that isn't valid JSON or lacks a required field is logged and dropped. No status is sent, because there is no task ID to send it to.

## Status updates

Every status update is a JSON object with the full current state:

```json
{
  "task_id": "deploy-2026-001",
  "state": "failed",
  "created_at": "2026-06-15T09:30:00.123456Z",
  "started_at": "2026-06-15T09:30:01.000000Z",
  "completed_at": "2026-06-15T09:30:44.900000Z",
  "duration_seconds": 43.9,
  "tasks_total": 8,
  "tasks_ok": 14,
  "tasks_changed": 1,
  "tasks_failed": 1,
  "tasks_skipped": 0,
  "tasks_unreachable": 0,
  "return_code": 2,
  "error_message": "Task 'Restart nginx': fatal: [web01]: FAILED! => {\"changed\": false, \"msg\": \"Unable to start service nginx\"}\n  Message: Unable to start service nginx"
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `task_id` | string | From the request |
| `state` | string | `running`, `success`, `failed`, `cancelled` or `timeout` |
| `created_at` | string | RFC 3339 UTC, when the worker accepted the task |
| `started_at` | string or null | When `ansible-playbook` started |
| `completed_at` | string or null | When the task finished |
| `duration_seconds` | number or null | Run time, set when the task finishes after it started |
| `tasks_total` | integer | Ansible tasks seen |
| `tasks_ok` | integer | `ok` results |
| `tasks_changed` | integer | `changed` results |
| `tasks_failed` | integer | `failed` results |
| `tasks_skipped` | integer | `skipped` results |
| `tasks_unreachable` | integer | `unreachable` results |
| `return_code` | integer or null | Exit code of `ansible-playbook` |
| `error_message` | string or null | Why the task failed |

A run counts as `success` only when `ansible-playbook` exits with 0 and no host failed or was unreachable.

Some failures happen before Ansible starts: a playbook or inventory that is invalid or missing, `extra_vars` that fail the checks, or a failed `git pull`. A full queue is rejected the same way, with `error_message` set to `Queue full (max: <max_queue_size>)`. These all send a single `failed` status with `started_at` and `return_code` set to null.

## Transports

### MQTT

The worker subscribes to the tasks topic at QoS 2. By default it joins a shared subscription, so each task goes to one worker in the group:

```
$share/ansible-worker-<group>/<prefix>/<group>/tasks
```

With `worker.shared_subscription: false` it subscribes to `<prefix>/<group>/tasks` directly, and every worker in the group runs every task.

Status updates are published at QoS 1 with the retain flag set, so the broker keeps the latest status of each task:

```
<prefix>/<group>/tasks/<task_id>/status
```

With `worker.suffix_status_with_worker_id: true`, each worker publishes to its own subtopic, `.../status/<worker_id>`. This needs `worker.worker_id`.

`<prefix>` is `worker.topic_prefix` and `<group>` is `worker.group_name`. The worker connects twice with a clean session: as `ansible-worker-<group>-<uuid>` to receive and as `ansible-worker-pub-<group>-<uuid>` to publish.

### HTTP

The worker polls `GET <base_url>/tasks` every `poll_interval` seconds. The endpoint answers with one task request, a JSON array of them, or `204 No Content`.

Status updates go to `POST <base_url>/tasks/<task_id>/status` with the status object as the JSON body. Every request carries an `X-Worker-Group: <group>` header and the configured bearer token or basic auth.

## Configuration

The worker reads a YAML file, `config.yaml` by default; pass another with `--config`. `--validate` checks the file and exits.

Any value can use `${VAR_NAME}` to read an environment variable. The worker refuses to start when the variable isn't set. Use this for secrets:

```yaml
mqtt:
  password: "${MQTT_PASSWORD}"
```

A complete MQTT config:

```yaml
transport: mqtt

mqtt:
  host: "mqtt.example.com"
  port: 8883
  username: "worker"
  password: "${MQTT_PASSWORD}"
  tls_enabled: true
  tls_ca_cert: "/etc/ansible-worker/ca.crt"

worker:
  group_name: "production"
  playbook_directory: "/opt/ansible/playbooks"

log_level: "INFO"
```

For HTTP, set `transport: http` and replace the `mqtt` block:

```yaml
http:
  base_url: "https://api.example.com/ansible"
  bearer_token: "${API_TOKEN}"
```

### Top level

| Key | Default | Notes |
| --- | --- | --- |
| `transport` | `mqtt` | `mqtt` or `http` |
| `mqtt` | | Required with `transport: mqtt` |
| `http` | | Required with `transport: http` |
| `worker` | | Required |
| `log_level` | `INFO` | `TRACE`, `DEBUG`, `INFO`, `WARN` or `ERROR` |

### `worker`

| Key | Default | Notes |
| --- | --- | --- |
| `group_name` | required | Used in topics, the shared subscription and the `X-Worker-Group` header |
| `playbook_directory` | required | Must exist. Playbooks and inventory files must be inside it |
| `worker_id` | | Required with `suffix_status_with_worker_id` |
| `topic_prefix` | `ansible` | MQTT only |
| `shared_subscription` | `true` | MQTT only. `false` sends every task to every worker in the group |
| `suffix_status_with_worker_id` | `false` | MQTT only. Publish status to `.../status/<worker_id>` |
| `max_queue_size` | `100` | Requests beyond this are rejected |
| `task_timeout` | `3600` | Default timeout per task, in seconds |
| `ansible_playbook_path` | `ansible-playbook` | |
| `git_path` | `git` | Used for `git_pull` |

### `mqtt`

| Key | Default | Notes |
| --- | --- | --- |
| `host` | required | |
| `port` | `1883` | |
| `username` | | Only sent when `password` is set too |
| `password` | | |
| `keepalive` | `60` | Seconds |
| `tls_enabled` | `false` | |
| `tls_ca_cert` | | CA file. Without it, the Mozilla root store bundled in the binary is used |
| `tls_client_cert` | | Client certificate for mutual TLS |
| `tls_client_key` | | Key for `tls_client_cert` |

### `http`

| Key | Default | Notes |
| --- | --- | --- |
| `base_url` | required | |
| `poll_interval` | `5` | Seconds between polls |
| `timeout` | `30` | Request timeout in seconds |
| `connect_timeout` | `10` | Seconds |
| `bearer_token` | | |
| `username` | | Basic auth, together with `password` |
| `password` | | |
| `tls_ca_cert` | | Extra CA to trust |
| `tls_client_cert` | | Client certificate for mutual TLS |
| `tls_client_key` | | Key for `tls_client_cert` |
| `tls_insecure` | `false` | Skips certificate verification. Don't use it in production |

## License

MIT
