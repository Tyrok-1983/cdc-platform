
# ===== Этап сборки: JDK + Maven, компилятор НЕ попадает в финальный образ =====
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
# кэш зависимостей: отдельно, чтобы правки кода не переопускали скачивание
RUN mvn -q -B dependency:go-offline
COPY src ./src
# юнит-тесты выполняются внутри сборки: локальная машина и CI идут одним путём
# (интеграционные тесты требуют Docker — запускаются локально, см. README)
RUN mvn -q -B -DexcludedGroups=integration test
RUN mvn -q -B -DskipTests package

# ===== Этап запуска: только JRE =====
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /app/target/cdc-consumer-*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
