# Kafka image consumer

Stream consumer for a plant-image system running on Kubernetes.

Images of pepper, potato, and tomato plants are produced into Kafka. My consumer reads those topics and keeps a MongoDB copy up to date. A separate batch job in the same platform copies data on a schedule. Prometheus and Grafana show both paths side by side.

The image APIs, camera job, databases, Kafka cluster, batch synchronizer, and dashboards were provided as the course platform. The service I wrote is in [`consumer/`](consumer/).

## Consumer

`consumer/consumer.py`

- Subscribes to `potato`, `tomato`, and `pepper`
- Upserts each message into `imagedbplantconsumer` by image id
- Commits the Kafka offset only after the write succeeds
- Exposes `/health`, a per-plant count, and a lookup by image id

```text
consumer/
  consumer.py
  dockerfile
  requirements.txt
  docker-compose.yml
  health-check.ps1
  deploy/          Kubernetes Deployment, Service, and Ingress
```

## Run the consumer locally

The platform has to be up first so Kafka and MongoDB exist. From this folder, on Minikube:

```bash
sh start.stg.sh
sh open.stg.sh
```

Then build and run the consumer image from `consumer/`. The container reads `KAFKA_SERVER` and `MONGODB_HOST`. Defaults point at the in-cluster service names.

Deployment steps, ports, and the GKE path are in [DEPLOYMENT.md](DEPLOYMENT.md).

## What this demonstrates

- A consumer that does not commit an offset until MongoDB has the document
- The same workload deployed as a container on Kubernetes
- Staging and production manifests for Minikube and Google Kubernetes Engine
- A concrete comparison between stream processing and the platform's batch synchronizer
