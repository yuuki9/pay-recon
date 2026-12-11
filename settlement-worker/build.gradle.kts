// Spring Boot BOM이 관리하는 Testcontainers 버전을 올린다.
// 1.19.x(docker-java 3.3.x)는 GitHub Actions 러너의 Docker Engine 29에서 도커 환경을 찾지 못해
// 통합 테스트를 조용히 skip했다. 원인은 docker-java가 Remote API 1.32로 호출하는 것(데몬 최소 1.44)이고,
// 1.21.4(docker-java 3.4.2)는 API 버전을 협상한다. 버전만 올려서 CI에서 두 통합 테스트가 실행되는 것을 확인했다.
extra["testcontainers.version"] = "1.21.4"

dependencies {
    add("implementation", "org.springframework.boot:spring-boot-starter-web")
    add("implementation", "org.springframework.boot:spring-boot-starter-data-jpa")
    add("implementation", "org.springframework.boot:spring-boot-starter-actuator")
    add("implementation", "org.springframework.kafka:spring-kafka")
    add("implementation", "com.fasterxml.jackson.module:jackson-module-kotlin")
    add("implementation", "org.flywaydb:flyway-core")
    add("implementation", "org.flywaydb:flyway-database-postgresql")
    add("implementation", "io.micrometer:micrometer-registry-prometheus")
    add("runtimeOnly", "org.postgresql:postgresql")

    // 통합 테스트용. 도커가 없는 환경에서는 @Testcontainers(disabledWithoutDocker = true)로 skip된다.
    add("testImplementation", "org.testcontainers:junit-jupiter")
    add("testImplementation", "org.testcontainers:postgresql")
    add("testImplementation", "org.springframework.kafka:spring-kafka-test")
}

// bootJar 결과만 build/libs에 남긴다. Dockerfile이 jar 하나를 그대로 복사한다.
tasks.named("jar") { enabled = false }
