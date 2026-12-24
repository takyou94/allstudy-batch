ARG RUNTIME_IMAGE=eclipse-temurin:21-jdk-ubi10-minimal

FROM ${RUNTIME_IMAGE} AS runner

WORKDIR /app

# CI(Maven)에서 빌드된 target 디렉토리 안의 jar 파일을 복사하여 사용
COPY target/allstudy-batch.jar /app/allstudy-batch.jar

# 비 root 사용자 / 그룹 생성 (UBI minimal에 useradd가 없으면 설치)
RUN (command -v useradd > /dev/null || microdnf install -y shadow-utils) \
   && groupadd -r -g 1001 system \
   && useradd -r -u 1001 -g system -m itleader

# 애플리케이션 디렉토리 권한 조정
RUN chown -R itleader:system /app

# 비 root 계정으로 실행
USER itleader

# 배치는 HTTP 포트 노출이 불필요하므로 EXPOSE 생략

ENV JAVA_OPTS=""

# exec로 JVM을 PID 1로 실행(SIGTERM/종료코드 정상 전달)하며, K8s CronJob의 args를 그대로 전달
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/allstudy-batch.jar \"$@\"", "--"]
CMD []
