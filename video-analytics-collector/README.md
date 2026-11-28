# Video analytics collector

Collector service for a multi-service camera pipeline, plus the Kubernetes manifests that run it.

A camera posts a frame. The collector stores it in MongoDB and forwards it to image analysis and face recognition. If people are detected, it notifies the section service. If a known person is detected, it notifies the alert service.

Camera, image analysis, face recognition, section, and alert containers were provided course images (`ccuni/*`). I wrote the collector, its Docker image, the compose file, and the Kubernetes manifests.

## Collector

`collector/app/main.py` is a FastAPI app.

- `POST /frame` validates the payload, stores the frame, and calls the downstream services
- Readiness and liveness endpoints for Kubernetes probes
- MongoDB connection from `MONGODB_URL`

```text
collector/
  app/main.py
  Dockerfile
  requirements.txt
manifests/           Deployments, Services, Ingress, HPA, metrics-server
docker-compose.yml   Local run of the pipeline
report.pdf           Write-up
```

## Run locally

Docker Compose starts the collector together with the provided service images and MongoDB:

```bash
docker compose up --build
```

The collector listens on port `31700`.

## Kubernetes

Manifests set resource requests and limits, HTTP probes, and a horizontal pod autoscaler on the collector (1–3 replicas, target 60% CPU). The collector image is the one I built and pushed to Google Container Registry. The other services pull the course images.

The longer write-up is `report.pdf`.
