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

    // 통합 테스트용. 도커가 없는 환경에서는 해당 테스트가 @Disabled로 건너뛴다.
    add("testImplementation", "org.testcontainers:junit-jupiter")
    add("testImplementation", "org.testcontainers:postgresql")
    add("testImplementation", "org.springframework.kafka:spring-kafka-test")
}

// bootJar 결과만 build/libs에 남긴다. Dockerfile이 jar 하나를 그대로 복사한다.
tasks.named("jar") { enabled = false }
