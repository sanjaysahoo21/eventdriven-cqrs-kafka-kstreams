FROM maven:3.9.6-eclipse-temurin-17 AS builder
WORKDIR /app
# Copy root POM first (required for multi-module build)
COPY pom.xml .
COPY command-service/pom.xml command-service/
COPY query-service/pom.xml query-service/
# Resolve dependencies offline to leverage Docker cache
RUN mvn dependency:go-offline -pl command-service -am -B -q || true
COPY command-service/src command-service/src
RUN mvn clean package -pl command-service -am -DskipTests -B

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
# Run as non-root user for security
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
COPY --from=builder /app/command-service/target/*.jar app.jar
RUN chown appuser:appgroup app.jar
USER appuser
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
