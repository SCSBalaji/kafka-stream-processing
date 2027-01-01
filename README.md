# Kafka Stream Processing for IoT Telemetry

A Python producer replays sensor readings from a CSV file into Apache Kafka. Three consumers validate the messages, batch valid readings into PostgreSQL and send malformed records to a dead-letter topic. Prometheus and Grafana track broker health and consumer lag.

The project runs locally with Docker Compose and deploys to a single Azure VM through GitHub Actions. The producer runs once per CSV replay and then exits.

[Quick start](#quick-start) · [Verification](#verification) · [Monitoring](#monitoring) · [Benchmarks](#benchmarks) · [Azure deployment](#azure-deployment) · [Troubleshooting](#troubleshooting)

## Architecture

```mermaid
flowchart TD
    A[Telemetry CSV] --> B[Python producer]
    B --> C[Kafka · 3 brokers and 3 partitions]
    C --> D[Consumer group · 3 workers]
    D -->|Valid readings| E[(PostgreSQL)]
    D -->|Invalid messages| F[Kafka dead-letter topic]
    C -.-> G[Kafka Exporter]
    G --> H[Prometheus]
    H --> I[Grafana]
```

| Component | Configuration |
| --- | --- |
| Producer | Python 3.11, pandas, kafka-python, 5,000-row CSV chunks, 32 KiB batches, 20 ms linger, gzip, `acks=all` |
| Kafka | ZooKeeper, 3 brokers, replication factor 3, minimum 2 in-sync replicas |
| Consumers | `iot-consumer-group`, up to 500 messages per batch, 5-second flush interval |
| PostgreSQL | psycopg2 bulk inserts, one pooled connection per consumer, index on `(device, ts DESC)` |
| Monitoring | Kafka Exporter, Prometheus scraping every 10 seconds, provisioned Grafana dashboard |

## Quick start

Install Docker with Compose v2. Use Bash on Linux or macOS, or Git Bash with Docker Desktop on Windows. Run commands from the repository root. Python dependencies are installed in the images.

### 1. Prepare the dataset

The repository does not include the CSV. Create the directories and place your file at `dataset/iot_telemetry_data.csv`.

```bash
mkdir -p dataset logs
docker compose version
docker compose config -q
```

For a quick test, save the following as `dataset/iot_telemetry_data.csv` if you do not already have a dataset.

```csv
ts,device,co,humidity,light,lpg,motion,smoke,temp
1594512094.123,sensor_01,0.002,45.2,true,0.004,false,0.012,26.5
1594512095.456,sensor_02,0.003,48.1,false,0.005,true,0.014,27.0
```

Use nonempty device names, Boolean values for `light` and `motion`, and finite numbers for the remaining fields. Each row becomes a JSON message. The sample is for functional verification only.

### 2. Start the infrastructure and create both topics

The local Compose override adds monitoring automatically. Start the brokers first so the topics have the intended partition and replica counts before consumers connect.

```bash
docker compose up -d zookeeper broker broker2 broker3 postgres
BROKERS=broker:9092,broker2:9092,broker3:9092
docker compose exec broker kafka-broker-api-versions --bootstrap-server "$BROKERS"
```

Wait until all three brokers respond. Then run the following in the same terminal.

```bash
for topic in kafka-topic-postgress kafka-topic-postgress-dlq; do
  docker compose exec -T broker kafka-topics --bootstrap-server "$BROKERS" \
    --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 3
done
```

### 3. Run the pipeline

```bash
docker compose up -d --build --scale consumer=3
docker compose logs -f producer
```

Look for the producer summary, zero delivery errors and no queue failures. An exit code of `0` is normal after the CSV finishes. Press Ctrl+C to leave the log view. Consumers stay running.

## Verification

```bash
docker compose ps -a
docker compose logs --tail=20 consumer
docker compose exec broker kafka-consumer-groups \
  --bootstrap-server broker:9092,broker2:9092,broker3:9092 \
  --describe --group iot-consumer-group --timeout 60000
docker compose exec postgres psql -U postgres_user -d postgres \
  -c "SELECT count(*) FROM telemtry_data;"
```

Expect three assigned consumers and zero lag after processing finishes. A fresh database should contain two rows for the sample above. With a larger file, compare the row count with the number of distinct `(ts, device)` pairs. Zero lag alone does not prove every message was valid.

The names `telemtry_data` and `kafka-topic-postgress` match the implementation.

### Replay or stop

```bash
docker compose start producer   # Replay the CSV after the producer exits
docker compose stop             # Stop containers without removing them
docker compose start            # Resume existing containers, including the producer
```

Replaying the file creates new Kafka messages. PostgreSQL ignores existing primary keys, so replaying unchanged readings does not add rows. Local Kafka and PostgreSQL storage is not configured like the named production volumes. Use `stop` when you want to resume the same local containers.

## Reliability and tests

- **At-least-once processing.** Consumers commit Kafka offsets only after database writes and required dead-letter deliveries succeed. A crash can replay work. The primary key prevents duplicate database rows, but repeated dead-letter entries are possible.
- **Database retries.** Connection and operational errors trigger retries after 2, 4 and 8 seconds. After exhaustion the consumer exits without advancing that batch's offsets. Compose restarts the failed worker.
- **Invalid messages.** Each dead-letter record contains the source topic, partition and offset, an error description and the original payload encoded as Base64 when present.

Run the six consumer tests with simulated Kafka and database connections.

```bash
docker compose exec consumer python test_step8.py
```

To test the live error path, send one malformed message. This intentionally adds one record to the input topic. After the next flush, inspect the newest dead-letter record in Kafka UI or read the topic from the beginning.

```bash
echo 'INVALID_JSON_MESSAGE' | docker compose exec -T broker kafka-console-producer \
  --bootstrap-server broker:9092 --topic kafka-topic-postgress

docker compose exec broker kafka-console-consumer --bootstrap-server broker:9092 \
  --topic kafka-topic-postgress-dlq --from-beginning --max-messages 1 --timeout-ms 15000
```

## Monitoring

| Local service | What to check |
| --- | --- |
| [Kafka UI](http://localhost:8080) | Topics, replicas, messages and consumer assignments |
| [Kafka Exporter](http://localhost:9308/metrics) | Raw Kafka metrics |
| [Prometheus targets](http://localhost:9090/targets) | Kafka exporter target is UP |
| [Grafana](http://localhost:3000) | Open **Dashboards → IoT Kafka** for broker count, consumers, lag and under-replicated partitions |

On a fresh local Grafana instance, sign in with `admin` / `admin` and change the password. Use the local Compose files only on a trusted development machine. They publish database and broker ports and include development credentials.

## Benchmarks

Keep the local infrastructure running and let regular ingestion finish. Use a full dataset with at least 10,000 rows for the commands below.

```bash
bash benchmark.sh --limit 10000
bash benchmark.sh --rounds 3
```

The benchmark publishes the dataset once, then drains the same backlog with one, two and three consumer processes. Each trial uses a separate group and a fresh PostgreSQL table with the application indexes. The script rotates the order across rounds and cleans up temporary tables and topics after normal completion.

Results appear in `benchmark-results/` as a performance CSV, Docker resource samples and an execution log.

### Local results

Median of three rounds with 405,184 messages and 405,171 unique database keys per trial.

| Consumers | Drain time | Messages/s | Rows/s | Final lag |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 56.24 s | 7,205 | 7,205 | 0 |
| 2 | 64.80 s | 6,253 | 6,253 | 0 |
| 3 | 46.55 s | 8,704 | 8,704 | 0 |

Three consumers improved median throughput by **20.8%** over one. Drain time includes worker startup and group assignment. Publishing finishes before consumption begins, so these figures measure local backlog processing. Live end-to-end latency and Azure throughput were not measured.

## Azure deployment

The production setup uses one Ubuntu 24.04 x64 VM, Docker Compose and named volumes. All three brokers share the same VM, so a host failure can take down the entire pipeline. Keep independent backups of important data.

### 1. Publish a release

1. In GitHub, set **Settings → Secrets and variables → Actions → Variables → ENABLE_DEPLOY** to `true`.
2. Push a trusted commit to `main`. Check **Actions → IoT pipeline** for passing tests and the `azure-release` artifact. The workflow retains it for three days. Manual workflow runs and pull requests run checks only.
3. Create a fine-grained GitHub token limited to this repository with **Actions: Read-only** and repository metadata access. Keep the token private and renew it before expiry.

### 2. Prepare the VM

Create a fresh Ubuntu 24.04 x64 VM with username `azureuser`, SSH key authentication and inbound TCP 22 restricted to your IP. Keep database, broker and dashboard ports private. Use LF line endings for shell scripts.

From your laptop, replace the IP and key path below.

```bash
VM_IP="YOUR_AZURE_PUBLIC_IP"
VM_KEY="$HOME/.ssh/kafka-stream-key.pem"
REMOTE="azureuser@$VM_IP"

ssh -i "$VM_KEY" "$REMOTE" 'mkdir -p ~/iot/dataset'
scp -i "$VM_KEY" deploy/azure-*.sh deploy/setup.sh "$REMOTE:~/iot/"
scp -i "$VM_KEY" dataset/iot_telemetry_data.csv "$REMOTE:~/iot/dataset/"
ssh -i "$VM_KEY" "$REMOTE" 'bash ~/iot/azure-install.sh'
ssh -i "$VM_KEY" "$REMOTE"
```

The installer adds the user to the Docker group. The new SSH session picks up that membership. Run the following **on the VM**.

```bash
docker info
bash ~/iot/azure-enable.sh
```

Enter `OWNER/REPOSITORY` and the read-only token when prompted. Setup creates `~/iot/runtime.env` for database and Grafana passwords and `~/iot/token` for GitHub access. Keep these files off GitHub.

### 3. Verify and ingest

The systemd timer checks the latest push to `main` about every five minutes. A successful run with an unexpired artifact supplies the tested images and configuration. The deployment script creates both topics, starts three consumers and updates `~/iot/current` after health checks pass.

```bash
systemctl list-timers iot-release.timer
sudo journalctl -u iot-release.service -n 50 --no-pager
readlink ~/iot/current
bash ~/iot/current/deploy/run.sh ps
```

Compare the release directory name with the deployed commit SHA in GitHub. CSV ingestion is intentionally manual on Azure. Run it once, then check the database after consumers catch up.

```bash
bash ~/iot/current/deploy/run.sh run --rm producer
bash ~/iot/current/deploy/run.sh logs --tail=20 consumer
bash ~/iot/current/deploy/run.sh exec postgres psql -U postgres_user -d postgres \
  -c "SELECT count(*) FROM telemtry_data;"
```

### 4. View Azure dashboards

Run the tunnel **on your laptop** in a terminal where `VM_KEY` and `REMOTE` are set. Leave it open.

```bash
ssh -i "$VM_KEY" -N -L 3001:127.0.0.1:3000 -L 9091:127.0.0.1:9090 "$REMOTE"
```

Open [Azure Grafana](http://localhost:3001) or [Azure Prometheus](http://localhost:9091/targets). Use Grafana user `admin` and the generated `GRAFANA_PASSWORD` from the VM's `~/iot/runtime.env`.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Producer exits before reading the CSV | Confirm the path and header, then inspect `docker compose logs --tail=50 producer`. |
| Broker DNS or coordinator timeout | Check `docker compose ps -a` and broker logs. Retry the three-broker command under Verification after startup. |
| Replay inserts zero rows | Check for existing `(ts, device)` keys and inspect the dead-letter topic. |
| Schema changes are missing | PostgreSQL runs `db/init.sql` when initializing an empty database. Apply later changes explicitly to existing databases. |
| Azure still shows an older commit | Check the latest **push** run on `main`, artifact expiry and token access. Run `sudo systemctl start iot-release.service` on the VM and inspect the journal. |

## Repository guide

| Path | Purpose |
| --- | --- |
| `producer/`, `consumer/` | Python services, Dockerfiles, requirements, tests and benchmark worker |
| `db/init.sql` | Telemetry table and indexes |
| `docker-compose.yml`, `docker-compose.override.yml` | Local pipeline and monitoring |
| `monitoring/` | Prometheus configuration and Grafana provisioning |
| `benchmark.sh` | Benchmark runner and resource sampling |
| `compose.prod.yml`, `deploy/` | VM services, installation and release management |
| `.github/workflows/iot.yml` | Automated checks, image builds and release packaging |
