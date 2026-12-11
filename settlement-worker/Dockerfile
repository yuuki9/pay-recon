# 이미지 빌드에는 gradle 공식 이미지를 쓴다(로컬·CI는 저장소의 gradlew 사용).
FROM gradle:8.10-jdk21 AS build
WORKDIR /src
COPY --chown=gradle:gradle . .
RUN gradle :settlement-worker:bootJar --no-daemon

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/settlement-worker/build/libs/*.jar /app/app.jar
COPY --from=build /src/sample-data /app/sample-data
EXPOSE 8082
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
