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
}

// bootJar 결과만 build/libs에 남긴다. Dockerfile이 jar 하나를 그대로 복사한다.
tasks.named("jar") { enabled = false }
