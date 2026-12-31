# Phase 2: RustFS object storage

RustFS is the S3-compatible storage layer of the lakehouse. It will hold every Iceberg data and metadata file.

**Result:** RustFS runs in the `lakehouse` namespace with a persistent volume and a `warehouse` bucket. Files can be written, read and deleted, and the bucket survives a Pod restart.

## Environment

| Item | Value |
|---|---|
| Machine | Windows 11, 16 GB RAM, 8 GB allocated to Docker (7.6 GiB usable) |
| Cluster | Docker Desktop Kubernetes, type kind, 1 node, v1.36.1 |
| Context | `docker-desktop` |
| StorageClass | `standard` (`rancher.io/local-path`) |
| RustFS image | `rustfs/rustfs:1.0.4` |
| AWS CLI image | `amazon/aws-cli:2.39.3` |

Run all commands in WSL bash from the repository root.

## How it fits together

```text
S3 clients (AWS CLI now; Lakekeeper and Spark later)
        |
        v
Service "rustfs"  (9000 = S3 API, 9001 = web console)
        |
        v
RustFS Pod  <-- ConfigMap (settings) + Secret (keys)
        |
        v
PVC "rustfs-data"  -->  disk inside the kind node
```

| Object | Name | Purpose |
|---|---|---|
| Namespace | `lakehouse` | Groups all project resources |
| Secret | `rustfs-credentials` | Access key and secret key |
| ConfigMap | `rustfs-config` | Non-secret settings |
| PVC | `rustfs-data` | Persistent storage for the lakehouse files |
| Deployment | `rustfs` | Keeps one RustFS Pod running |
| Service | `rustfs` | Stable name and address inside the cluster |
| Job | `create-warehouse-bucket` | Creates the bucket and tests file operations |

## Files

```text
infrastructure/
    namespace.yaml
    rustfs/
        rustfs.yaml
        create-bucket-job.yaml
```

## How to read a Kubernetes YAML file

A manifest describes what should exist. Kubernetes compares it with what is running and makes the changes needed. Almost every manifest has the same four parts:

| Field | Meaning |
|---|---|
| `apiVersion` | Which Kubernetes API defines this object: `v1` for core objects, `apps/v1` for Deployments, `batch/v1` for Jobs |
| `kind` | The type of object |
| `metadata` | Its name, namespace and labels |
| `spec` | What you want it to look like (a ConfigMap uses `data` instead) |

YAML rules used in these files:

- Indentation shows what belongs to what. Use spaces, never tabs.
- A line starting with `-` is an item in a list.
- `---` separates several objects in one file.
- `{ name: s3, port: 9000 }` is a short way to write the same fields on separate lines.
- Quotes keep a value as text. ConfigMap values must be text, so `"true"` needs quotes.

## Step 1: Create the namespace

`infrastructure/namespace.yaml`

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: lakehouse
```

A namespace is a named group of resources. It has no `spec` here because the name is all it needs. Every other object in this phase sets `namespace: lakehouse` to join it.

```bash
kubectl apply -f infrastructure/namespace.yaml
```

## Step 2: Create the credentials

The secret key is generated randomly and stored only in the cluster. It is never written to a file, so it cannot be committed to GitHub by accident.

```bash
kubectl create secret generic rustfs-credentials -n lakehouse \
  --from-literal=RUSTFS_ACCESS_KEY=lakehouse-admin \
  --from-literal=RUSTFS_SECRET_KEY="$(openssl rand -hex 24)"
```

Check it without showing the values:

```bash
kubectl describe secret rustfs-credentials -n lakehouse
```

## Step 3: Deploy RustFS

`infrastructure/rustfs/rustfs.yaml`

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: rustfs-config
  namespace: lakehouse
data:
  RUSTFS_VOLUMES: "/data"
  RUSTFS_ADDRESS: ":9000"
  RUSTFS_CONSOLE_ENABLE: "true"
  RUSTFS_CONSOLE_ADDRESS: ":9001"
  RUSTFS_OBS_LOG_DIRECTORY: ""
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: rustfs-data
  namespace: lakehouse
spec:
  storageClassName: standard
  accessModes: ["ReadWriteOnce"]
  resources:
    requests:
      storage: 20Gi
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rustfs
  namespace: lakehouse
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels: { app: rustfs }
  template:
    metadata:
      labels: { app: rustfs }
    spec:
      enableServiceLinks: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
      containers:
        - name: rustfs
          image: rustfs/rustfs:1.0.4
          command: ["/usr/bin/rustfs"]
          envFrom:
            - configMapRef: { name: rustfs-config }
            - secretRef: { name: rustfs-credentials }
          ports:
            - { name: s3, containerPort: 9000 }
            - { name: console, containerPort: 9001 }
          readinessProbe:
            httpGet: { path: /health/ready, port: s3 }
            initialDelaySeconds: 10
            periodSeconds: 5
            timeoutSeconds: 3
          livenessProbe:
            httpGet: { path: /health, port: s3 }
            initialDelaySeconds: 30
            periodSeconds: 10
            timeoutSeconds: 3
          resources:
            requests: { cpu: 100m, memory: 256Mi }
            limits: { cpu: "1", memory: 1Gi }
          securityContext:
            allowPrivilegeEscalation: false
            capabilities: { drop: ["ALL"] }
          volumeMounts:
            - { name: data, mountPath: /data }
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: rustfs-data
---
apiVersion: v1
kind: Service
metadata:
  name: rustfs
  namespace: lakehouse
spec:
  type: ClusterIP
  selector: { app: rustfs }
  ports:
    - { name: s3, port: 9000, targetPort: s3 }
    - { name: console, port: 9001, targetPort: console }
```

This file holds four objects. They connect to each other by name and label:

```text
Service --(label app: rustfs)--> Pod --(claimName: rustfs-data)--> PVC
                                  ^
                                  |-- configMapRef: rustfs-config
                                  |-- secretRef: rustfs-credentials
```

If one of these names is misspelled, that connection breaks.

### ConfigMap: settings

Each entry under `data` becomes an environment variable in the container.

| Entry | Meaning |
|---|---|
| `RUSTFS_VOLUMES: "/data"` | Folder where RustFS stores objects. It must match the `mountPath` in the Deployment, or data goes to temporary storage. |
| `RUSTFS_ADDRESS: ":9000"` | Listen for S3 requests on port 9000, on every network interface |
| `RUSTFS_CONSOLE_ENABLE: "true"` | Turn on the web console |
| `RUSTFS_CONSOLE_ADDRESS: ":9001"` | Serve the console on port 9001 |
| `RUSTFS_OBS_LOG_DIRECTORY: ""` | Empty means logs go to stdout, where `kubectl logs` can read them |

Changing a ConfigMap does not update a running Pod. Restart the Deployment afterwards.

### PersistentVolumeClaim: storage request

| Field | Meaning |
|---|---|
| `storageClassName: standard` | Which type of storage to use. Its provisioner creates the real volume automatically. |
| `accessModes: ["ReadWriteOnce"]` | The volume can be mounted for reading and writing by one node at a time |
| `resources.requests.storage: 20Gi` | The size requested. This storage type does not enforce it and cannot resize it later. |

The claim stays `Pending` until a Pod uses it. That is normal for this StorageClass.

### Deployment: the running application

A Deployment does not run containers itself. It creates Pods from a template and replaces any that fail.

**Deployment level**

| Field | Meaning |
|---|---|
| `replicas: 1` | Run one Pod |
| `strategy.type: Recreate` | On an update, stop the old Pod before starting the new one. The default, `RollingUpdate`, would briefly run two Pods on the same data. |
| `selector.matchLabels` | How the Deployment recognises its own Pods. It must match the labels in the template. |
| `template` | The blueprint for each Pod. Everything below is inside it. |
| `template.metadata.labels` | The label `app: rustfs`, also used by the Service to find the Pod |

**Pod level**

| Field | Meaning |
|---|---|
| `enableServiceLinks: false` | Stops Kubernetes adding variables such as `RUSTFS_PORT`, which could be mistaken for RustFS settings |
| `runAsNonRoot: true` | Refuse to start if the container would run as root |
| `runAsUser` / `runAsGroup: 10001` | The account the RustFS image is built to use |
| `fsGroup: 10001` | Asks Kubernetes to give this group access to mounted volumes, for storage types that support it |
| `volumes` | Makes the PVC `rustfs-data` available to the Pod under the local name `data` |

**Container level**

| Field | Meaning |
|---|---|
| `image: rustfs/rustfs:1.0.4` | The image and a fixed version. `latest` could change without warning. |
| `command` | The program to start, replacing the image's own startup command |
| `envFrom` | Loads every entry of the ConfigMap and the Secret as environment variables |
| `ports` | Names the ports `s3` and `console`, so that probes and the Service can refer to them by name |
| `volumeMounts` | Places the volume named `data` at `/data` inside the container |
| `allowPrivilegeEscalation: false` | The process cannot gain more rights than it started with |
| `capabilities: drop: ["ALL"]` | Removes special Linux privileges that RustFS does not need |

**Health checks**

| Field | Readiness | Liveness |
|---|---|---|
| Question it answers | Can it take traffic? | Is it still working? |
| Path | `/health/ready` | `/health` |
| If it fails | The Service stops sending traffic to the Pod | The container is restarted |
| `initialDelaySeconds` | First check after 10 s | First check after 30 s |
| `periodSeconds` | Every 5 s | Every 10 s |
| `timeoutSeconds` | No reply in 3 s counts as a failure | Same |

By default, a probe must fail three times in a row before Kubernetes acts.

**Resources**

| Field | Meaning |
|---|---|
| `requests: cpu 100m, memory 256Mi` | Reserved for the Pod and used to decide whether it fits on the node. `100m` is one tenth of a CPU core. |
| `limits: cpu "1"` | At most one core. Going over only slows it down. |
| `limits: memory 1Gi` | At most 1 GiB. Going over gets the container killed (`OOMKilled`) and restarted. |

### Service: a stable address

A Pod gets a new IP address each time it is replaced. The Service gives clients one name that does not change.

| Field | Meaning |
|---|---|
| `type: ClusterIP` | Reachable only from inside the cluster, which is why the console needs `port-forward` |
| `selector: { app: rustfs }` | Send traffic to ready Pods with this label |
| `port` | The port clients connect to on the Service |
| `targetPort` | The container port that receives the traffic, given here by name |

Its full DNS name follows the pattern `<service>.<namespace>.svc.cluster.local`, which gives `rustfs.lakehouse.svc.cluster.local`.

### Deploy it

```bash
kubectl apply -f infrastructure/rustfs/rustfs.yaml
kubectl rollout status deployment/rustfs -n lakehouse --timeout=300s
kubectl get pods,pvc,svc -n lakehouse
```

Expected: the Pod is `1/1 Running` and the PVC is `Bound`.

## Step 4: Create and test the bucket

`infrastructure/rustfs/create-bucket-job.yaml`

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: create-warehouse-bucket
  namespace: lakehouse
spec:
  backoffLimit: 2
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: aws-cli
          image: amazon/aws-cli:2.39.3
          env:
            - { name: HOME, value: /tmp }
            - { name: AWS_REGION, value: us-east-1 }
            - { name: AWS_ENDPOINT_URL, value: "http://rustfs.lakehouse.svc.cluster.local:9000" }
            - name: AWS_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef: { name: rustfs-credentials, key: RUSTFS_ACCESS_KEY }
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef: { name: rustfs-credentials, key: RUSTFS_SECRET_KEY }
          command: ["sh", "-c"]
          args:
            - |
              set -eu
              aws configure set default.s3.addressing_style path
              if aws s3api head-bucket --bucket warehouse 2>/dev/null; then
                echo "Bucket already exists"
              else
                aws s3api create-bucket --bucket warehouse
                echo "Bucket created"
              fi
              echo "hello lakehouse" > /tmp/hello.txt
              aws s3 cp /tmp/hello.txt s3://warehouse/_test/hello.txt
              result="$(aws s3 cp s3://warehouse/_test/hello.txt -)"
              [ "$result" = "hello lakehouse" ]
              aws s3 rm s3://warehouse/_test/hello.txt
              echo "PASS: bucket, write, read and delete all work"
          resources:
            requests: { cpu: 100m, memory: 128Mi }
            limits: { cpu: 500m, memory: 384Mi }
```

A Job runs a task to completion and stops, unlike a Deployment, which keeps its Pod running.

**Job and Pod settings**

| Field | Meaning |
|---|---|
| `backoffLimit: 2` | Retry up to twice before marking the Job as failed |
| `restartPolicy: Never` | A failed container is not restarted in place. Each retry gets a new Pod, so the logs of the failed one remain. |

**Environment variables**

| Variable | Meaning |
|---|---|
| `HOME: /tmp` | A writable folder where the AWS CLI can save its configuration |
| `AWS_REGION` | A value S3 clients require. RustFS runs locally, so nothing goes to AWS. |
| `AWS_ENDPOINT_URL` | Sends requests to RustFS instead of Amazon |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Read from the Secret with `secretKeyRef`. This picks single keys and renames them, while `envFrom` loads everything under its original name. |

**The script**

`command: ["sh", "-c"]` starts a shell, and `args` holds the script to run. The `|` keeps its line breaks.

| Line | What it does |
|---|---|
| `set -eu` | Stop at the first error or undefined variable, so `PASS` is printed only if every step worked |
| `aws configure set ... path` | Use path-style addresses (`http://rustfs.../warehouse`), which need no extra DNS names |
| `head-bucket` | Check whether the bucket exists; create it if not |
| `aws s3 cp /tmp/hello.txt s3://...` | Test writing |
| `aws s3 cp s3://... -` | Test reading; `-` means print the file instead of saving it |
| `[ "$result" = "hello lakehouse" ]` | Check that the content read is what was written |
| `aws s3 rm` | Test deleting, and leave the bucket clean |

The Job is safe to rerun because it creates the bucket only if it is missing. The old Job is deleted first, because a finished Job does not run again when reapplied.

```bash
kubectl delete job create-warehouse-bucket -n lakehouse --ignore-not-found
kubectl apply -f infrastructure/rustfs/create-bucket-job.yaml
kubectl wait --for=condition=complete job/create-warehouse-bucket -n lakehouse --timeout=240s
kubectl logs job/create-warehouse-bucket -n lakehouse
```

Output from the first run:

```text
Bucket created
upload: ../tmp/hello.txt to s3://warehouse/_test/hello.txt
delete: s3://warehouse/_test/hello.txt
PASS: bucket, write, read and delete all work
```

## Step 5: Check that data survives a restart

```bash
kubectl rollout restart deployment/rustfs -n lakehouse
kubectl rollout status deployment/rustfs -n lakehouse --timeout=120s
```

Then run the four Step 4 commands again. The first log line changed from `Bucket created` to `Bucket already exists`, which shows that the bucket is stored on the PVC and not inside the Pod.

## Open the web console

Keep this running in a separate terminal:

```bash
kubectl port-forward -n lakehouse svc/rustfs 9000:9000 9001:9001
```

Open <http://localhost:9001>. If the page is blank or gives a 404, try <http://localhost:9001/rustfs/console/>.

The access key is `lakehouse-admin`. This prints the secret key (do not share or commit it):

```bash
kubectl get secret rustfs-credentials -n lakehouse \
  -o jsonpath='{.data.RUSTFS_SECRET_KEY}' | base64 -d; echo
```

Restarting RustFS breaks the port-forward, so start it again afterwards.

## Connection settings for other components

| Setting | Value |
|---|---|
| Endpoint (inside the cluster) | `http://rustfs.lakehouse.svc.cluster.local:9000` |
| Bucket | `warehouse` |
| Region | `us-east-1` (a label S3 clients require; nothing goes to AWS) |
| Addressing | Path-style |
| Credentials | Secret `rustfs-credentials` |

## Change the secret key

```bash
kubectl patch secret rustfs-credentials -n lakehouse \
  -p "{\"stringData\":{\"RUSTFS_SECRET_KEY\":\"$(openssl rand -hex 24)\"}}"
kubectl rollout restart deployment/rustfs -n lakehouse
kubectl rollout status deployment/rustfs -n lakehouse --timeout=120s
```

RustFS reads the key only when it starts, so the restart is required. Rerun Step 4 afterwards to confirm that the new key works.

## Troubleshooting

| Problem | What to check |
|---|---|
| Pod does not become ready | `kubectl describe pod -l app=rustfs -n lakehouse` and `kubectl logs deployment/rustfs -n lakehouse` |
| Pod shows `CreateContainerConfigError` | The Secret is probably missing; repeat Step 2 |
| `InvalidAccessKeyId` or `SignatureDoesNotMatch` | The Secret changed but RustFS was not restarted |
| `address already in use` during port-forward | Use another local port, such as `9101:9001`, and open `http://localhost:9101` |

## Limitations

- **Deleting the PVC `rustfs-data` or the `lakehouse` namespace deletes all lakehouse data.** The StorageClass reclaim policy is `Delete`.
- Deleting or resetting the cluster also deletes the data, because it is stored inside the kind node.
- The 20Gi size is a request, not an enforced limit. The real limit is free disk space.
- There is one RustFS Pod, one volume and no TLS. This is a learning setup, not a production one.