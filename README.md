# Backend Exercise — Maven Intake + Ledger

Two independent Java 21 Maven Spring Boot projects: `ledger/` and `intake/`. Both run embedded Tomcat for HTTP health checks and grpc-java servers for exercise RPCs. Generated Java gRPC classes are produced from the included proto files at Maven build time.

## IntelliJ IDEA
Open `ledger/pom.xml` and `intake/pom.xml` as Maven projects separately. Set JDK 21, reload Maven, run Ledger first then Intake via each `Application.java`.

## Ports
Ledger HTTP 8081 / gRPC 9091; Intake HTTP 8080 / gRPC 9090.
Ledger seed: `seed/accounts.csv`. Configure `LEDGER_SEED_FILE`, `LEDGER_ADDRESS`, and `LEDGER_DEADLINE_MS` or corresponding `application.yml` properties.

Build: `mvn clean package`; run: `mvn spring-boot:run`.

The .proto files are copied byte-for-byte, unchanged. See `DESIGN.md` for documented known exercise gaps.