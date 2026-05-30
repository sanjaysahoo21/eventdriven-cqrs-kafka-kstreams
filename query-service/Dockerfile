FROM maven:3.9.6-eclipse-temurin-17 AS builder
WORKDIR /app
# Copy root POM first (required for multi-module build)
COPY pom.xml .
COPY command-service/pom.xml command-service/
COPY query-service/pom.xml query-service/
# Resolve dependencies offline to leverage Docker cache
RUN mvn dependency:go-offline -pl query-service -am -B -q || true
COPY query-service/src query-service/src
RUN mvn clean package -pl query-service -am -DskipTests -B

# Use jammy (Ubuntu/glibc) — RocksDB native lib requires libstdc++.so.6 (not present in Alpine/musl)
FROM eclipse-temurin:17-jdk-jammy
WORKDIR /app
# Run as non-root user for security
RUN groupadd -r appgroup && useradd -r -g appgroup appuser
COPY --from=builder /app/query-service/target/*.jar app.jar
RUN chown appuser:appgroup app.jar
USER appuser
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "app.jar"]
