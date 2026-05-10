# syntax=docker/dockerfile:1.7

# ---- build stage ----
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY pom.xml ./
COPY src ./src
COPY infra ./infra
RUN --mount=type=cache,target=/root/.m2 \
    apt-get update && apt-get install -y --no-install-recommends maven \
 && mvn -B -ntp -DskipTests package

# ---- runtime stage ----
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/target/task-processor.jar /app/task-processor.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/task-processor.jar"]
