package com.allstudy.batch.common;

//

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * [CLI / K8s CronJob 전용 자동 실행 러너]
 * - [CLI 전용] -> --job.name 파싱 + 타입추론 + 실패 시 예외/비정상 종료
 * - app.batch.mode=cli 일 때만 Bean으로 활성화됨 (WEB 수동 모드에서는 동작하지 않음)
 * - 커맨드라인 인자에서 --job.name=<Job명>과 key=value 파라미터를 파싱해 BatchJobExecutor로 실행
 * - 실행 결과가 COMPLETED가 아니면 예외를 던져 비정상 종료 코드(1)를 발생시켜 스케줄러(K8s)가 실패를 감지하게 함
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "app.batch.mode", havingValue = "cli", matchIfMissing = true)
public class BatchJobRunner implements CommandLineRunner {

    private static final String JOB_NAME_PREFIX = "--job.name=";

    private final BatchJobExecutor batchJobExecutor;

    @Value("${spring.batch.job.name:NONE}")
    private String fallbackJobName;

    @Override
    public void run(String... args) {
        String jobName = null;
        Map<String, Object> jobParams = new LinkedHashMap<>();

        // --job.name= 은 실행할 Job명으로, 그 외 -- 없이 들어온 key=value는 배치 파라미터로 분리
        for (String arg : args) {
            if (arg.startsWith(JOB_NAME_PREFIX)) {
                jobName = arg.substring(JOB_NAME_PREFIX.length()).trim();
            } else if (!arg.startsWith("--")) {
                int idx = arg.indexOf('=');
                if (idx > 0) {
                    String key = arg.substring(0, idx).trim();
                    String val = arg.substring(idx + 1).trim();
                    if (!val.isEmpty()) {
                        jobParams.put(key, val);
                    }
                }
            }
        }

        // --job.name 인자가 없으면 환경변수 BATCH_JOB_NAME 값으로 폴백
        if (jobName == null || jobName.isBlank()) {
            jobName = fallbackJobName;
        }

        if (jobName == null || jobName.isBlank() || "NONE".equalsIgnoreCase(jobName)) {
            log.warn("[BatchJobRunner] 실행할 Job이 지정되지 않아 종료합니다. (--job.name=<jobName> 필요)");
            return;
        }

        JobExecution execution = batchJobExecutor.run(jobName, jobParams);

        // Step 실패 시 Spring Batch가 예외를 삼키고 FAILED 상태를 반환하므로 명시적으로 예외 발생
        if (execution.getStatus() != BatchStatus.COMPLETED) {
            throw new IllegalStateException(
                    String.format("배치 Job 비정상 종료: jobName=%s, executionId=%d, status=%s, exitCode=%s",
                            jobName,
                            execution.getId(),
                            execution.getStatus(),
                            execution.getExitStatus().getExitCode()));
        }
    }
}