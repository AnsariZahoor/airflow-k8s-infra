# Airflow on Kubernetes Infrastructure

GitOps-managed Apache Airflow 3.x deployment on Kubernetes (EKS) with FluxCD, backed DAGs in Docker, and path-based ingress per environment.

## Architecture

- **Airflow 3.1.7** (KubernetesExecutor)
- **FluxCD** — GitOps for Helm releases and Kubernetes resources
- **Helm** — Apache Airflow chart 1.19.0
- **ECR** — Docker images with baked DAGs
- **AWS ALB** — Single shared ALB with path-based routing (`/airflow-dev`, `/airflow-staging`, `/airflow-prod`)
- **GitHub Actions** — Build, test, and push images to ECR

## Repository Structure

```
.
├── dags/                    # ETL DAGs (baked into Docker image)
├── flux-system/             # Flux bootstrap components
├── ingresses/               # ALB Ingress per environment
├── namespaces/              # dev, staging, prod
├── releases/                # HelmRelease manifests per environment
├── services/                # NodePort services (airflow-webserver)
├── sources/                 # HelmRepository (apache-airflow)
├── tests/                   # pytest: DAG definitions, validation, integration
├── Dockerfile
├── requirements.txt
└── .github/workflows/       # CI/CD pipeline
```

## Prerequisites

- EKS cluster with `kubectl` access
- FluxCD bootstrapped (or bootstrap with `flux install`)
- AWS Load Balancer Controller installed (Helm) for ALB Ingress
- ECR repository for Airflow images
- GitHub repo with Actions enabled

## Setup

### 1. Bootstrap Flux

```bash
flux bootstrap github \
  --owner=<your-org> \
  --repository=airflow-k8s-infra \
  --branch=main \
  --path=flux-system
```

### 2. Configure GitOps resources

Ensure Flux reconciles the root path (`path: ./` in `gotk-sync.yaml`). You need a root `kustomization.yaml` that lists:

- `flux-system`
- `namespaces/dev.yml` (and staging/prod if used)
- `sources/airflow-repo.yml`
- `releases/airflow-dev.yml`
- `ingresses/airflow-ingress-dev.yml`
- `services/airflow-nodeport-dev.yml`

### 3. GitHub Actions secrets

| Secret            | Description                |
|-------------------|----------------------------|
| `AWS_ACCESS_KEY_ID` | IAM user access key       |
| `AWS_SECRET_ACCESS_KEY` | IAM user secret key   |

Optional vars (repository variables):

| Variable        | Default    |
|-----------------|------------|
| `AWS_REGION`    | `ap-south-1` |
| `ECR_REPOSITORY`| `airflow-dags` |

### 4. Per-environment configuration

- **ECR image tag**: `dev-latest`, `staging-latest`, `prod-latest` (set in `releases/airflow-*.yml`)
- **BASE_URL / ALB hostname**: Update `AIRFLOW__WEBSERVER__BASE_URL` and `AIRFLOW__WORKERS__EXECUTION_API_SERVER_URL` in each HelmRelease with your ALB URL.

## CI/CD Pipeline

| Branch  | Environment | Image tag      |
|---------|-------------|----------------|
| `dev`   | dev         | `dev-latest`, `dev-<sha>` |
| `staging` | staging   | `staging-latest`, `staging-<sha>` |
| `main`  | prod        | `prod-latest`, `prod-<sha>` |

Pipeline runs on push to `dags/`, `Dockerfile`, `requirements.txt`, or workflow changes. It:

1. Runs `pytest` (DAG definition, validation, integration)
2. Builds Docker image (no cache)
3. Pushes to ECR with `{env}-latest` and `{env}-{sha}` tags

Flux picks up changes when manifests in Git change; images use `pullPolicy: Always` and `{env}-latest` so new images are pulled.

## DAGs

Demo ETL DAGs (Airflow 3.x TaskFlow API):

- `etl_csv_to_warehouse` — CSV generate → validate → transform → load
- `etl_user_analytics` — User analytics pipeline
- `etl_weather_pipeline` — Weather data ETL

## Testing

```bash
pip install -r requirements.txt apache-airflow==3.1.7 pytest
pytest -v
```

## Path-Based Routing

Each environment is exposed on a path:

- Dev: `http://<ALB_HOST>/airflow-dev`
- Staging: `http://<ALB_HOST>/airflow-staging`
- Prod: `http://<ALB_HOST>/airflow-prod`

All use the same ALB (`alb.ingress.kubernetes.io/group.name: airflow-shared`).
