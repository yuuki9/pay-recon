// Spring Boot BOM이 관리하는 Testcontainers 버전을 올린다(settlement-worker와 같은 이유·같은 버전).
// 1.19.x(docker-java 3.3.x)는 GitHub Actions 러너의 Docker Engine 29에서 도커 환경을 찾지 못해
// 통합 테스트를 조용히 skip했다. 1.21.4(docker-java 3.4.2)는 Remote API 버전을 협상한다.
extra["testcontainers.version"] = "1.21.4"

dependencies {
    add("implementation", "org.springframework.boot:spring-boot-starter-web")
    add("implementation", "org.springframework.boot:spring-boot-starter-data-jpa")
    add("implementation", "org.springframework.boot:spring-boot-starter-validation")
    add("implementation", "org.springframework.boot:spring-boot-starter-actuator")
    add("implementation", "org.springframework.kafka:spring-kafka")
    add("implementation", "com.fasterxml.jackson.module:jackson-module-kotlin")
    add("implementation", "org.flywaydb:flyway-core")
    add("implementation", "org.flywaydb:flyway-database-postgresql")
    add("implementation", "io.micrometer:micrometer-registry-prometheus")
    add("runtimeOnly", "org.postgresql:postgresql")

    // 아웃박스 벌크 UPDATE JPQL을 실제 Postgres에서 실행하는 통합 테스트용.
    // 도커가 없는 환경에서는 @Testcontainers(disabledWithoutDocker = true)로 클래스 전체가 skip된다.
    add("testImplementation", "org.testcontainers:junit-jupiter")
    add("testImplementation", "org.testcontainers:postgresql")
}

// bootJar 결과만 build/libs에 남긴다. Dockerfile이 jar 하나를 그대로 복사한다.
tasks.named("jar") { enabled = false }
