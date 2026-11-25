# The flow server: a JRE and the assembled jar (which has the UI). No RUN steps, so the image is built for any platform
# (linux/arm64 for the Raspberry Pi) without emulation. See deploy.sh.
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --chown=1000:1000 data/ /data/
COPY flow-server.jar /app/flow-server.jar
USER 1000:1000
ENV FLOW_DATA_DIR=/data \
    FLOW_PORT=8080 \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["java", "-jar", "/app/flow-server.jar"]
