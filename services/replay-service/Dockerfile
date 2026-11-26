FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml ./
COPY backend/pom.xml backend/pom.xml
COPY libs ./libs
COPY services ./services
RUN mvn -B -q -pl services/replay-service -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app
COPY --from=build /workspace/services/replay-service/target/replay-service-1.0.0.jar /app/app.jar
USER app
EXPOSE 8085
HEALTHCHECK --interval=10s --timeout=3s --retries=15 --start-period=30s \
  CMD wget -qO- http://localhost:8085/actuator/health > /dev/null || exit 1
ENTRYPOINT ["java","-jar","/app/app.jar"]
