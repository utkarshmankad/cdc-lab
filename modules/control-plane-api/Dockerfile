FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70
RUN apk upgrade --no-cache
WORKDIR /app
COPY target/control-plane-api-*.jar api.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java","-jar","api.jar"]
