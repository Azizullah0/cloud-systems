# cloud-systems

One cloud project with three services: a hash-partitioned store, a Kafka consumer on Kubernetes, and a collector for a multi-service video pipeline. I designed, implemented, and ran each service.

| Service | What it does | Stack |
| --- | --- | --- |
| [distributed-key-value-store](distributed-key-value-store/) | Directory plus bucket processes, hash routing, SQLite per bucket, HTTP dictionary API | Python, SQLite, HTTP |
| [kafka-image-consumer](kafka-image-consumer/) | Kafka consumer that upserts plant images into MongoDB, plus Kubernetes deploy for Minikube and GKE | Python, FastAPI, Kafka, MongoDB, Kubernetes |
| [video-analytics-collector](video-analytics-collector/) | Collector API, Docker image, and Kubernetes manifests for a camera-to-alert pipeline | Python, FastAPI, MongoDB, Docker, Kubernetes |

## distributed-key-value-store

A directory server maps `MD5(key) % bucket_count` onto independent bucket processes. Each bucket stores records in its own SQLite file. The client speaks to the directory only: insert, delete, search, and range query.

Measured on 1,547,896 records with 4 buckets, the split stayed within 0.05 points of 25% each. `distributed-key-value-store/demo.mp4` is a short run of the test harness.

## kafka-image-consumer

The surrounding platform (image APIs, camera job, MongoDB, Kafka, batch synchronizer, Prometheus, Grafana) was the course environment. My service is `kafka-image-consumer/consumer/`: it subscribes to the `potato`, `tomato`, and `pepper` topics, upserts each message into the consumer database, commits offsets manually, and exposes health and query endpoints.

Staging manifests target Minikube. Production manifests target Google Kubernetes Engine. Grafana was used to compare that stream path with the existing batch synchronizer.

## video-analytics-collector

Cameras, image analysis, and face recognition were provided container images. I wrote the collector: it accepts a frame, stores it in MongoDB, sends it to image analysis and face recognition, then forwards detections to the section service and known faces to the alert service.

`video-analytics-collector/manifests/` is the Kubernetes layout I wrote for that pipeline, including readiness and liveness probes, resource requests, and a horizontal pod autoscaler on the collector. `docker-compose.yml` runs the same path locally.

## Resume line

Built cloud-systems, a three-service cloud project: a hash-partitioned key-value store in Python, a Kafka consumer that upserts plant images into MongoDB on Kubernetes, and a FastAPI video collector with Docker, probes, and CPU-based autoscaling.
