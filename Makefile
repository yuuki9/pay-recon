# Gradle wrapper(gradlew)가 저장소에 포함되어 있다. JDK 21만 있으면 바로 빌드된다.

.PHONY: help up down logs build test detekt check load clean

help:
	@echo "make up      - postgres, kafka, prometheus, grafana 기동 (앱 제외)"
	@echo "make up-all  - 앱 컨테이너까지 기동 (첫 실행은 이미지 빌드로 오래 걸린다)"
	@echo "make down    - 컨테이너 종료"
	@echo "make build   - ./gradlew build"
	@echo "make test    - 테스트만 실행"
	@echo "make detekt  - 정적 분석"
	@echo "make load    - k6 부하 테스트 (BASE_URL 기본 http://localhost:8081)"
	@echo "make check   - test + detekt"

up:
	docker compose up -d postgres kafka prometheus grafana

up-all:
	docker compose --profile app up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

build:
	./gradlew build

test:
	./gradlew test

detekt:
	./gradlew detekt

check: test detekt

load:
	k6 run -e BASE_URL=$${BASE_URL:-http://localhost:8081} k6/load-test.js

clean:
	./gradlew clean
