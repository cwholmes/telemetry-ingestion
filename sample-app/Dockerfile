# ==============================================================================
# Stage 1: Build Quarkus fast-jar with Maven (Java 21)
# ==============================================================================
FROM maven:3.9.9-eclipse-temurin-21 AS builder

WORKDIR /workspace
COPY pom.xml ./
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B package -DskipTests

# ==============================================================================
# Stage 2: Minimal JRE 21 Runtime
# ==============================================================================
FROM eclipse-temurin:21-jre AS runtime

WORKDIR /app
COPY --from=builder /workspace/target/quarkus-app/lib/ /app/lib/
COPY --from=builder /workspace/target/quarkus-app/*.jar /app/
COPY --from=builder /workspace/target/quarkus-app/app/ /app/app/
COPY --from=builder /workspace/target/quarkus-app/quarkus/ /app/quarkus/

EXPOSE 8080

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -Djava.util.logging.manager=org.jboss.logmanager.LogManager"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/quarkus-run.jar"]
