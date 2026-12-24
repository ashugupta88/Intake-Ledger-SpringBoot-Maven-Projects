# Ledger Spring Boot Maven project

Java 21, Maven, Spring Boot embedded Tomcat and grpc-java server. Proto Java/grpc sources are generated during Maven build.

## IntelliJ IDEA
1. Open this folder and select `pom.xml` as Maven project.
2. Configure Project SDK to Java 21; reload Maven.
3. Run `com.exercise.ledger.Application` or use Maven `spring-boot:run`.

HTTP health: `http://localhost:8081/health`
gRPC: `9091`

CLI: `mvn clean package` then `mvn spring-boot:run`.
