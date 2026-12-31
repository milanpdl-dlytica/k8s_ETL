# Phase 3: Lakekeeper catalog

Lakekeeper is the Iceberg REST catalog of the lakehouse. It keeps track of which tables exist and which metadata file is current for each one.

**Result:** Lakekeeper runs in the `lakehouse` namespace, stores its records in PostgreSQL, and has a warehouse named `lakehouse` that points to the RustFS bucket `warehouse`.

## Contents

1. [Why Iceberg needs a catalog](#why-iceberg-needs-a-catalog)
2. [Architecture](#architecture)
3. [Environment and files](#environment-and-files)
4. [Step 1: Deploy PostgreSQL](#step-1-deploy-postgresql)
5. [Step 2: Deploy Lakekeeper](#step-2-deploy-lakekeeper)
6. [Step 3: Initialize Lakekeeper](#step-3-initialize-lakekeeper)
7. [Step 4: Create the warehouse](#step-4-create-the-warehouse)
8. [Step 5: Test the REST API with a table](#step-5-test-the-rest-api-with-a-table)
9. [Connection settings for Spark](#connection-settings-for-spark)
10. [Operations](#operations)
11. [Troubleshooting](#troubleshooting)
12. [Limitations](#limitations)
13. [Interview questions](#interview-questions)

## Why Iceberg needs a catalog

An Iceberg table is a set of files in object storage:

```text
metadata file  -->  manifest list  -->  manifests  -->  data files (Parquet)
(schema, snapshots)  (one snapshot)     (file lists)    (rows)
```

Files are never changed in place. Every write adds new files and a **new metadata file**, which leaves two questions:

1. **Which metadata file is current?** Listing a folder cannot answer this reliably.
2. **What if two jobs write at the same time?** One must win, and the other must notice and retry.

The catalog answers both. It stores one pointer per table and changes it in a single all-or-nothing step called a **commit**:

```text
Before:  bronze.orders  -->  00001-....metadata.json
After:   bronze.orders  -->  00002-....metadata.json
```

A reader sees the old version or the new one, never a half-finished write.

Iceberg defines a standard REST API for catalogs. Any engine that supports it, such as Spark, Trino or Flink, can use the same tables through Lakekeeper.

## Architecture

```text
                  1. Where is the table? / Commit this change
Spark, curl, UI ------------------------------> Lakekeeper :8181
      |                                              |        |
      |                             table pointers,  |        |  writes the table's
      |                             encrypted keys   |        |  metadata files
      |                                              v        |
      |                                        PostgreSQL     |
      |                                          :5432        |
      |                                                       v
      +--- 2. Read and write files ---------------------->  RustFS :9000
              (with temporary credentials)               bucket "warehouse"
```

| Component | Stores | If it is lost |
|---|---|---|
| RustFS | Data files and Iceberg metadata files | The table contents are gone |
| PostgreSQL | Table names, current metadata pointers, warehouse settings, encrypted storage credentials | The files remain, but nothing records which ones form each table |
| Lakekeeper Pod | Nothing | Kubernetes starts a new one |

### Names that are easy to confuse

| Word | Meaning 1 | Meaning 2 |
|---|---|---|
| warehouse | RustFS **bucket** `warehouse`: where files are kept | Lakekeeper **warehouse** `lakehouse`: a catalog entry with the bucket, folder and credentials to use |
| namespace | **Kubernetes** namespace `lakehouse`: groups Pods and Services | **Iceberg** namespace such as `bronze`: groups tables, like a database schema |

The structure inside Lakekeeper:

```text
Server
  Project (default)
    Warehouse "lakehouse"      -->  s3://warehouse/iceberg/
      Namespace "bronze"            (created in later phases)
        Table "orders"
```

## Environment and files

| Item | Value |
|---|---|
| Lakekeeper image | `quay.io/lakekeeper/catalog:v0.14.2` |
| PostgreSQL image | `postgres:17.12-alpine3.24` (Lakekeeper needs version 15 or newer) |
| curl image | `curlimages/curl:8.23.0` |
| Kubernetes namespace | `lakehouse` |
| StorageClass | `standard` |
| Required first | RustFS running, with the `warehouse` bucket (see `02-rustfs.md`) |

```text
infrastructure/
    lakekeeper/
        postgres.yaml                  Service + StatefulSet
        lakekeeper.yaml                ConfigMap + Deployment + Service
        create-warehouse-job.yaml      Job
```

| Secret | Contents | Used by |
|---|---|---|
| `postgres-credentials` | Database user, name and password | PostgreSQL, Lakekeeper |
| `lakekeeper-secrets` | Encryption key | Lakekeeper |
| `rustfs-credentials` | RustFS keys, from Phase 2 | The warehouse Job |

Secrets are created by command, so no password is written to a file in this repository. Run all commands in WSL bash from the repository root.

## Step 1: Deploy PostgreSQL

### Create the credentials

```bash
kubectl create secret generic postgres-credentials -n lakehouse \
  --from-literal=POSTGRES_USER=lakekeeper \
  --from-literal=POSTGRES_DB=lakekeeper \
  --from-literal=POSTGRES_PASSWORD="$(openssl rand -hex 24)"
```

The PostgreSQL image reads these three variables the first time it starts with an empty volume, and creates the user and database from them. Changing the Secret later does **not** change the password inside the database.

### Manifest

`infrastructure/lakekeeper/postgres.yaml`

```yaml
apiVersion: v1
kind: Service
metadata:
  name: postgres
  namespace: lakehouse
spec:
  clusterIP: None
  selector: { app: postgres }
  ports:
    - { name: postgres, port: 5432, targetPort: postgres }
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: postgres
  namespace: lakehouse
spec:
  serviceName: postgres
  replicas: 1
  selector:
    matchLabels: { app: postgres }
  template:
    metadata:
      labels: { app: postgres }
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 70
        runAsGroup: 70
        fsGroup: 70
      containers:
        - name: postgres
          image: postgres:17.12-alpine3.24
          envFrom:
            - secretRef: { name: postgres-credentials }
          env:
            - { name: PGDATA, value: /var/lib/postgresql/data/pgdata }
          ports:
            - { name: postgres, containerPort: 5432 }
          readinessProbe:
            exec:
              command: ["sh", "-c", "pg_isready -h 127.0.0.1 -U $POSTGRES_USER -d $POSTGRES_DB"]
            initialDelaySeconds: 5
            periodSeconds: 5
          resources:
            requests: { cpu: 100m, memory: 128Mi }
            limits: { cpu: "1", memory: 512Mi }
          volumeMounts:
            - { name: data, mountPath: /var/lib/postgresql/data }
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        storageClassName: standard
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 5Gi
```

### Manifest explained

**Why a StatefulSet and not a Deployment?** Each Pod keeps a fixed name (`postgres-0`) and its own PVC. A replacement Pod gets the same name and reconnects to the same data, which suits a database.

| Field | Meaning |
|---|---|
| `clusterIP: None` | A *headless* Service. The name `postgres` resolves directly to the Pod's IP address. |
| `serviceName: postgres` | Links the StatefulSet to that Service for stable DNS names |
| `runAsUser: 70` | The `postgres` account in Alpine-based images |
| `envFrom` | Loads the user, database name and password from the Secret |
| `PGDATA` | Keeps the database files in a subfolder that PostgreSQL creates and owns, because it is strict about the ownership of its data folder |
| `readinessProbe.exec` | Runs `pg_isready` in the container. The Pod is ready only when PostgreSQL accepts connections. |
| `limits.memory: 512Mi` | Enough for a small catalog database |
| `volumeClaimTemplates` | Creates one PVC per Pod, named `<template>-<pod>`: `data-postgres-0` |

### Deploy and verify

```bash
kubectl apply -f infrastructure/lakekeeper/postgres.yaml
kubectl rollout status statefulset/postgres -n lakehouse --timeout=240s
kubectl get pods,pvc -n lakehouse
kubectl exec postgres-0 -n lakehouse -- psql -U lakekeeper -d lakekeeper -c "SELECT version();"
```

Verified result: `postgres-0` was `1/1 Running`, `data-postgres-0` was `Bound`, and the query returned `PostgreSQL 17.12`.

## Step 2: Deploy Lakekeeper

### Create the encryption key

```bash
kubectl create secret generic lakekeeper-secrets -n lakehouse \
  --from-literal=LAKEKEEPER__PG_ENCRYPTION_KEY="$(openssl rand -hex 32)"
```

Lakekeeper encrypts the RustFS credentials with this key before saving them in PostgreSQL.

> **Do not change or delete this key.** Without it, Lakekeeper cannot read the stored credentials.

### Manifest

`infrastructure/lakekeeper/lakekeeper.yaml`

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: lakekeeper-config
  namespace: lakehouse
data:
  LAKEKEEPER__PG_HOST_W: "postgres"
  LAKEKEEPER__PG_PORT: "5432"
  LAKEKEEPER__PG_USER: "lakekeeper"
  LAKEKEEPER__PG_DATABASE: "lakekeeper"
  LAKEKEEPER__PG_READ_POOL_CONNECTIONS: "5"
  LAKEKEEPER__PG_WRITE_POOL_CONNECTIONS: "5"
  LAKEKEEPER__LISTEN_PORT: "8181"
  RUST_LOG: "info"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: lakekeeper
  namespace: lakehouse
spec:
  replicas: 1
  selector:
    matchLabels: { app: lakekeeper }
  template:
    metadata:
      labels: { app: lakekeeper }
    spec:
      enableServiceLinks: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65534
      initContainers:
        - name: migrate
          image: quay.io/lakekeeper/catalog:v0.14.2
          args: ["migrate"]
          envFrom:
            - configMapRef: { name: lakekeeper-config }
            - secretRef: { name: lakekeeper-secrets }
          env:
            - name: LAKEKEEPER__PG_PASSWORD
              valueFrom:
                secretKeyRef: { name: postgres-credentials, key: POSTGRES_PASSWORD }
          resources:
            requests: { cpu: 100m, memory: 128Mi }
            limits: { cpu: "1", memory: 512Mi }
      containers:
        - name: lakekeeper
          image: quay.io/lakekeeper/catalog:v0.14.2
          args: ["serve"]
          envFrom:
            - configMapRef: { name: lakekeeper-config }
            - secretRef: { name: lakekeeper-secrets }
          env:
            - name: LAKEKEEPER__PG_PASSWORD
              valueFrom:
                secretKeyRef: { name: postgres-credentials, key: POSTGRES_PASSWORD }
          ports:
            - { name: http, containerPort: 8181 }
          readinessProbe:
            httpGet: { path: /health, port: http }
            periodSeconds: 5
            timeoutSeconds: 5
          livenessProbe:
            httpGet: { path: /health, port: http }
            initialDelaySeconds: 30
            periodSeconds: 10
            timeoutSeconds: 5
          resources:
            requests: { cpu: 100m, memory: 128Mi }
            limits: { cpu: "1", memory: 512Mi }
          securityContext:
            allowPrivilegeEscalation: false
            capabilities: { drop: ["ALL"] }
---
apiVersion: v1
kind: Service
metadata:
  name: lakekeeper
  namespace: lakehouse
spec:
  type: ClusterIP
  selector: { app: lakekeeper }
  ports:
    - { name: http, port: 8181, targetPort: http }
```

### Manifest explained

**ConfigMap**

| Entry | Meaning |
|---|---|
| `LAKEKEEPER__PG_HOST_W` | Database host for writes. Reads use it too when no read host is set. The value is just the Service name because both are in the same Kubernetes namespace. |
| `LAKEKEEPER__PG_PORT`, `_USER`, `_DATABASE` | The remaining connection details. The password comes from a Secret. |
| `LAKEKEEPER__PG_READ_POOL_CONNECTIONS`, `..._WRITE_...` | At most 5 open connections for each purpose, to keep PostgreSQL small |
| `LAKEKEEPER__LISTEN_PORT` | Port for the REST API and web UI |
| `RUST_LOG` | Log detail. Use `debug` temporarily when investigating a problem. |

Lakekeeper settings start with `LAKEKEEPER__`, with **two** underscores.

**Deployment**

| Field | Meaning |
|---|---|
| Kind `Deployment`, no PVC | Lakekeeper keeps nothing in its Pod, so any Pod can be replaced freely |
| `initContainers` | Run to completion before the main container starts. If `migrate` fails, the server does not start. |
| `args: ["migrate"]` | Creates or updates Lakekeeper's tables in PostgreSQL. It runs on every Pod start and only applies what is missing. |
| `args: ["serve"]` | Starts the server. `args` passes a subcommand to the program built into the image. |
| `envFrom` + `env` | `envFrom` loads whole ConfigMaps and Secrets. `env` picks one key and renames it from `POSTGRES_PASSWORD` to the name Lakekeeper expects. |
| `runAsUser: 65532` | The non-root account used by the official Helm chart |
| `readinessProbe`, `livenessProbe` | Call `/health` to decide whether to send traffic to the Pod and whether to restart it |

**Service:** gives Lakekeeper the internal address `http://lakekeeper:8181`.

### Deploy and verify

```bash
docker manifest inspect quay.io/lakekeeper/catalog:v0.14.2 > /dev/null && echo "TAG OK"

kubectl apply -f infrastructure/lakekeeper/lakekeeper.yaml
kubectl rollout status deployment/lakekeeper -n lakehouse --timeout=240s
kubectl exec postgres-0 -n lakehouse -- psql -U lakekeeper -d lakekeeper -c \
  "SELECT count(*) AS tables FROM information_schema.tables WHERE table_schema = 'public';"
kubectl get --raw /api/v1/namespaces/lakehouse/services/lakekeeper:8181/proxy/health; echo
```

Verified result:

- The migration created 53 tables.
- The health check returned `"health":"ok"`, with every catalog and secrets connection pool reporting `ok`.

`kubectl get --raw .../proxy/...` reaches a Service through the Kubernetes API server, so no port-forward is needed.

## Step 3: Initialize Lakekeeper

A new server must be initialized once ("bootstrapped"), which includes accepting its terms of use. This is done by a person in the browser and is deliberately not scripted.

```bash
kubectl port-forward -n lakehouse svc/lakekeeper 8181:8181
```

Open <http://localhost:8181/ui>, read the terms and complete the setup.

Check the result:

```bash
kubectl get --raw /api/v1/namespaces/lakehouse/services/lakekeeper:8181/proxy/management/v1/info; echo
```

Expected: the response contains `"bootstrapped":true`.

## Step 4: Create the warehouse

### Manifest

`infrastructure/lakekeeper/create-warehouse-job.yaml`

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: create-lakekeeper-warehouse
  namespace: lakehouse
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: curl
          image: curlimages/curl:8.23.0
          env:
            - { name: API, value: "http://lakekeeper:8181" }
            - name: S3_ACCESS_KEY
              valueFrom:
                secretKeyRef: { name: rustfs-credentials, key: RUSTFS_ACCESS_KEY }
            - name: S3_SECRET_KEY
              valueFrom:
                secretKeyRef: { name: rustfs-credentials, key: RUSTFS_SECRET_KEY }
          command: ["sh", "-c"]
          args:
            - |
              set -eu
              if curl -fsS "$API/management/v1/warehouse" | grep -q '"name":"lakehouse"'; then
                echo "Warehouse already exists"
              else
                cat > /tmp/warehouse.json <<JSON
              {
                "warehouse-name": "lakehouse",
                "project-id": "00000000-0000-0000-0000-000000000000",
                "storage-profile": {
                  "type": "s3",
                  "flavor": "s3-compat",
                  "bucket": "warehouse",
                  "key-prefix": "iceberg",
                  "endpoint": "http://rustfs.lakehouse.svc.cluster.local:9000",
                  "region": "us-east-1",
                  "path-style-access": true,
                  "sts-enabled": true,
                  "remote-signing-enabled": false
                },
                "storage-credential": {
                  "type": "s3",
                  "credential-type": "access-key",
                  "access-key-id": "$S3_ACCESS_KEY",
                  "secret-access-key": "$S3_SECRET_KEY"
                },
                "delete-profile": { "type": "hard" }
              }
              JSON
                code="$(curl -sS -o /tmp/response.json -w '%{http_code}' \
                  -X POST "$API/management/v1/warehouse" \
                  -H 'Content-Type: application/json' \
                  --data @/tmp/warehouse.json)"
                echo "HTTP $code"
                cat /tmp/response.json; echo
                [ "$code" = "201" ]
              fi
              curl -fsS "$API/catalog/v1/config?warehouse=lakehouse"; echo
              echo "PASS: warehouse is registered and the Iceberg REST API answers"
          resources:
            requests: { cpu: 50m, memory: 32Mi }
            limits: { cpu: 200m, memory: 64Mi }
```

### Manifest explained

**Job settings**

| Field | Meaning |
|---|---|
| `backoffLimit: 0` | Do not retry. A failure here is a configuration problem, so the first error message is the useful one. |
| `secretKeyRef` | Reads the RustFS keys when the container starts, so they never appear in this file |

**Storage profile: where files go**

| Setting | Meaning |
|---|---|
| `type: s3`, `flavor: s3-compat` | S3 protocol, but not Amazon's own service. The default flavor is `aws`. |
| `bucket`, `key-prefix` | All tables are stored under `s3://warehouse/iceberg/` |
| `endpoint` | RustFS inside the cluster. The full DNS name works from any Kubernetes namespace. |
| `region` | A value S3 clients require; nothing goes to AWS |
| `path-style-access: true` | Uses `http://rustfs.../warehouse`, not `http://warehouse.rustfs...`, which would need extra DNS names |
| `sts-enabled: true` | Lakekeeper can hand out temporary credentials |
| `remote-signing-enabled: false` | Turns off the alternative method, described below |

**Other settings**

| Setting | Meaning |
|---|---|
| `storage-credential` | The keys Lakekeeper itself uses for RustFS. They are stored encrypted in PostgreSQL. |
| `delete-profile: hard` | Dropped tables are removed immediately, with no recovery period |

**The script**

1. `set -eu` stops at the first error, so `PASS` appears only if every step worked.
2. The Job lists the warehouses and does nothing if `lakehouse` already exists, so it is safe to rerun.
3. Otherwise it sends the settings and requires HTTP `201` (created).
4. Finally, it calls `/catalog/v1/config`, the first request every Iceberg client makes.

Lakekeeper has two APIs on the same port: `/management/v1/...` for administration, and `/catalog/v1/...`, the standard Iceberg REST API.

### How Spark gets access to files

| Method | How it works |
|---|---|
| **Temporary credentials** (used here) | Lakekeeper asks RustFS for short-lived keys through STS and gives them to the client. This warehouse uses a validity of 3600 seconds. |
| Remote signing | The client asks Lakekeeper to sign each storage request |
| Static keys | Every client holds the permanent keys |

With temporary credentials, Spark never needs the RustFS admin key. Lakekeeper's documentation also prefers this method for S3-compatible stores that do not fully check signed requests.

### Run and verify

```bash
kubectl delete job create-lakekeeper-warehouse -n lakehouse --ignore-not-found
kubectl apply -f infrastructure/lakekeeper/create-warehouse-job.yaml
kubectl wait --for=condition=complete job/create-lakekeeper-warehouse -n lakehouse --timeout=90s
kubectl logs job/create-lakekeeper-warehouse -n lakehouse
```

Verified result: `HTTP 201`, `"status":"active"`, and `PASS: warehouse is registered and the Iceberg REST API answers`. The response contains no keys.

## Step 5: Test the REST API with a table

This creates an Iceberg table with nothing but HTTP requests, which is what Spark does behind the scenes. Keep the port-forward from Step 3 running.

**Get the warehouse ID.** It is the `prefix` in every catalog URL:

```bash
PREFIX=$(curl -sS "http://localhost:8181/catalog/v1/config?warehouse=lakehouse" \
  | grep -o '"prefix":"[^"]*"' | cut -d'"' -f4)
CATALOG="http://localhost:8181/catalog/v1/$PREFIX"
echo "$CATALOG"
```

**Create an Iceberg namespace:**

```bash
curl -sS -X POST "$CATALOG/namespaces" \
  -H 'Content-Type: application/json' \
  -d '{"namespace":["smoke_test"]}'; echo
```

**Create a table and request temporary credentials:**

```bash
curl -sS -X POST "$CATALOG/namespaces/smoke_test/tables" \
  -H 'Content-Type: application/json' \
  -H 'X-Iceberg-Access-Delegation: vended-credentials' \
  -d '{"name":"hello","schema":{"type":"struct","schema-id":0,"fields":[
        {"id":1,"name":"id","type":"long","required":false},
        {"id":2,"name":"name","type":"string","required":false}]}}' \
  -o /tmp/table.json -w 'HTTP %{http_code}\n'

grep -o '"metadata-location":"[^"]*"' /tmp/table.json
grep -q '"s3.session-token"' /tmp/table.json && echo "TEMPORARY CREDENTIALS OK"
```

Expected: `HTTP 200`, a path under `s3://warehouse/iceberg/`, and `TEMPORARY CREDENTIALS OK`.

`/tmp/table.json` contains working temporary keys, so do not share it.

| In the request | Meaning |
|---|---|
| Field `id` numbers | Iceberg tracks columns by ID, not by name. This is why a column can be renamed without rewriting data. |
| `X-Iceberg-Access-Delegation` | Asks for short-lived keys for this table |

In the RustFS console, the table has a `metadata` folder with one file and no data files, because it has no rows yet.

**Clean up:**

```bash
curl -sS -X DELETE "$CATALOG/namespaces/smoke_test/tables/hello?purgeRequested=true" -w 'HTTP %{http_code}\n'
curl -sS -X DELETE "$CATALOG/namespaces/smoke_test" -w 'HTTP %{http_code}\n'
rm /tmp/table.json
```

Expected: `HTTP 204` twice. `purgeRequested=true` also deletes the table's files.

## Connection settings for Spark

| Setting | Value |
|---|---|
| Catalog type | Iceberg REST |
| URI (inside the cluster) | `http://lakekeeper:8181/catalog` |
| Warehouse | `lakehouse` |
| Credential method | Header `X-Iceberg-Access-Delegation: vended-credentials` |
| Authentication | None |

## Operations

**View logs**

```bash
kubectl logs deployment/lakekeeper -n lakehouse -c lakekeeper --tail=50
kubectl logs deployment/lakekeeper -n lakehouse -c migrate
```

**Restart Lakekeeper.** This is safe, because all its data is in PostgreSQL:

```bash
kubectl rollout restart deployment/lakekeeper -n lakehouse
```

**Back up the catalog database**

```bash
mkdir -p backups
kubectl exec postgres-0 -n lakehouse -- pg_dump -U lakekeeper lakekeeper > backups/lakekeeper.sql
```

Add `backups/` to `.gitignore`. A full recovery needs three things from about the same time: this file, the encryption key, and the RustFS data.

**If the RustFS key changes,** Lakekeeper's stored copy is out of date and it can no longer access storage. Update the warehouse's storage credential in Lakekeeper as well, through its web UI or management API. This has not been tested in this project, so check the documentation for your version first. Rerunning the warehouse Job does not help, because it skips a warehouse that already exists.

**Upgrade Lakekeeper.** Read the release notes and back up the database first. Then change the image tag in **both** containers and apply the file. The `migrate` container updates the database before the new server starts.

## Troubleshooting

| Problem | Likely cause and what to do |
|---|---|
| Pod stuck at `Init:Error` or `Init:CrashLoopBackOff` | The migration failed. Read the `migrate` logs; the usual cause is that PostgreSQL is down or the password is wrong. |
| `password authentication failed` | The Secret changed after the database was created. The database keeps its original password. |
| `CreateContainerConfigError` | A Secret or ConfigMap is missing. Check with `kubectl get secret,configmap -n lakehouse`. |
| `ImagePullBackOff` | Wrong image tag, or no network connection. Run the `docker manifest inspect` check from Step 2. |
| Warehouse Job fails and the server is not bootstrapped | Complete Step 3 first |
| Warehouse error mentions `STS` or `AssumeRole` | RustFS did not issue temporary credentials. Check the RustFS logs. |
| Warehouse error mentions access denied or a signature | The RustFS keys are wrong, or RustFS was not restarted after a key change |
| `connection refused` on `localhost:8181` | The port-forward has stopped. Start it again. |

## Limitations

- **There is no authentication.** Anyone who can reach port 8181 can change or delete tables. That is acceptable only because the Service is internal to a local cluster. A production setup needs an identity provider and permissions.
- There is one Lakekeeper Pod and one PostgreSQL Pod, with no failover and no automatic backups.
- Traffic between components is not encrypted (HTTP, not HTTPS).
- The database user is a PostgreSQL superuser, because the image creates it that way. Production would use a restricted user.
- **Deleting the PVC `data-postgres-0`, the `lakehouse` namespace or the cluster deletes the catalog.**

## Interview questions

**Why does Iceberg need a catalog if the metadata is already in object storage?**
Something must record which metadata file is current and change that record atomically. Without it, readers could pick the wrong version and simultaneous writers could overwrite each other's work.

**What happens when two jobs commit at the same time?**
Each commit states which table version it started from. The first one succeeds. The second no longer matches the current state, so it is rejected and must retry against the new version.

**Does data pass through Lakekeeper?**
No. Data files move directly between Spark and object storage. Lakekeeper handles metadata and access, so it can stay small.

**Why use temporary credentials?**
Compute jobs never hold the permanent storage key, and leaked credentials stop working after a short time.

**Why is PostgreSQL a StatefulSet and Lakekeeper a Deployment?**
PostgreSQL has data that must stay attached to it. Lakekeeper stores nothing locally, so its Pods are interchangeable.

**Why use an init container for the migration?**
It guarantees that the database structure is ready before the server starts, including after an upgrade.