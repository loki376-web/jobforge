# Stage 1: Build executable JAR with JDK 21 and Maven Wrapper
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /app

COPY mvnw pom.xml ./
COPY .mvn .mvn
RUN chmod +x mvnw && ./mvnw -B -q dependency:go-offline || true

COPY src src
RUN ./mvnw -B -DskipTests package

# Stage 2: Minimal JRE 21 runtime image
FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app

RUN addgroup -S jobforge && adduser -S jobforge -G jobforge

COPY --from=build /app/target/*.jar app.jar
RUN chown jobforge:jobforge app.jar

USER jobforge

EXPOSE 8081

# Use exec form so SIGTERM reaches the JVM for graceful shutdown
ENTRYPOINT ["java", "-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
