# 이미지 빌드에는 gradle 공식 이미지를 쓴다(로컬·CI는 저장소의 gradlew 사용).
FROM gradle:8.10-jdk21 AS build
WORKDIR /src
COPY --chown=gradle:gradle . .
RUN gradle :order-api:bootJar --no-daemon

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/order-api/build/libs/*.jar /app/app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
