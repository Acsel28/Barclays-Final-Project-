# Build context = repo root: `docker build -f services/trade-producer/Dockerfile .`
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml ./
COPY backend/pom.xml backend/pom.xml
COPY libs ./libs
COPY services ./services
RUN mvn -B -q -pl services/trade-producer -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app
RUN mkdir -p /app/data && chown app:app /app/data
COPY --from=build /workspace/services/trade-producer/target/trade-producer-1.0.0.jar /app/app.jar
USER app
EXPOSE 8090
HEALTHCHECK --interval=10s --timeout=3s --retries=15 --start-period=30s \
  CMD wget -qO- http://localhost:8090/actuator/health > /dev/null || exit 1
ENTRYPOINT ["java","-jar","/app/app.jar"]
