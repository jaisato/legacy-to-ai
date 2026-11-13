# 0001 — Native Docker and compatible Spring families

Use Java 21, Spring Boot 3.5.16 and Spring AI BOM 1.1.8. Versions were resolved from Maven Central metadata on 2026-11-13; Spring AI 1.1 targets Boot 3.5 (https://github.com/spring-projects/spring-ai). The BOM establishes future compatibility without installing a model provider in the foundation.

Docker multi-stage builds and a containerized Maven runner eliminate host Maven requirements. Images are pinned by registry manifest digest. PostgreSQL 17 is isolated per Compose project; Testcontainers uses disposable databases. Production has no published origin ports; phase 9 adds Cloudflare ingress. The foundation DB user will be separated into migration and runtime roles before domain deployment.
