FROM maven:3.9.11-eclipse-temurin-21@sha256:6fdc855a6ed81d288ca7ca37ac6ff5e9308b612485c0801d70b25a858c83d237 AS build
WORKDIR /workspace
COPY pom.xml .
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -DskipTests package
FROM eclipse-temurin:21-jre-jammy@sha256:dff6eb46527bd293a3c06bbbe9e64e8c9f91f01905b5abbdad31761c03059d2c
# Ubuntu USN-9730-1: refresh the runtime glibc packages before the next base digest update.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        libc-bin=2.35-0ubuntu3.20 \
        libc6=2.35-0ubuntu3.20 \
        locales=2.35-0ubuntu3.20 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /workspace/target/legacy-to-ai-*.jar /app/application.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java","-XX:MaxRAMPercentage=70","-jar","/app/application.jar"]
