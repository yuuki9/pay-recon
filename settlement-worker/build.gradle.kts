// Spring Boot BOM이 관리하는 Testcontainers 버전을 올린다.
// 1.19.x의 docker-java는 Docker Engine 29(최소 Remote API 1.44)와 통신하지 못해
// Testcontainers가 도커 없음으로 판정하고 통합 테스트를 조용히 skip했다(CI 러너에서 확인).
// 1.21.x는 API 버전을 협상하고 1.44 엔드포인트를 안다.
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
