FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70
RUN apk upgrade --no-cache
WORKDIR /app
COPY target/lib/ lib/
COPY target/traffic-generator-*.jar generator.jar
COPY entrypoint.sh ./
USER 10003:10003
ENTRYPOINT ["./entrypoint.sh"]
