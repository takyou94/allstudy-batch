package com.allstudy.batch.common;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * [배치 시작·종료 공통 리스너]
 * - 배너 로그 + Step 통계 + FAILED 시 큐 상태 복구 및 임시 파일 정리
 * - beforeJob: 실행 Job 정보 및 전달된 파라미터 배너 로그 출력
 * - afterJob : 총 소요시간 및 Step별 Read/Filter/Write/Skip 처리 통계 출력
 * - FAILED 시: all_batch.etl_collect_queue에 RUNNING 상태로 고착된 작업 복구 + 부분 생성 임시 파일 정리
 */
@Slf4j
@Component
public class CommonJobExecutionListener implements JobExecutionListener {

    /** 추후 파일 생성 배치에서 임시 파일 경로를 JobExecutionContext에서 기록할 때 사용하는 키 */
    public static final String TEMP_FILE_PATHS_KEY = "tempFilePaths";

    private final JdbcClient batchJdbc;

    public CommonJobExecutionListener(@Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        this.batchJdbc = batchJdbc;
    }

    /** 배치 시작 직전 호출: Job 메타 정보와 입력 파라미터를 배너 형태로 로깅 */
    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("======================================================================");
        log.info("[BATCH START] Job={} | ExecutionId={} | InstanceId={}",
                jobExecution.getJobInstance().getJobName(),
                jobExecution.getId(),
                jobExecution.getJobInstance().getId());
        log.info("[PARAMETERS ] {}", jobExecution.getJobParameters());
        log.info("======================================================================");
    }

    /** 배치 종료 직후 호출: 소요시간·Step 통계 로깅 및 실패 시 후처리 실행 */
    @Override
    public void afterJob(JobExecution jobExecution) {
        try {
            long elapsedMs = calculateElapsedMs(jobExecution.getStartTime(), jobExecution.getEndTime());

            log.info("======================================================================");
            log.info("[BATCH END  ] Job={} | ExecutionId={} | Status={} | Elapsed={}ms",
                    jobExecution.getJobInstance().getJobName(),
                    jobExecution.getId(),
                    jobExecution.getStatus(),
                    elapsedMs);

            for (StepExecution step : jobExecution.getStepExecutions()) {
                log.info("  -> Step={} | Status={} | Read={} | Filter={} | Write={} | Skip={}",
                        step.getStepName(),
                        step.getStatus(),
                        step.getReadCount(),
                        step.getFilterCount(),
                        step.getWriteCount(),
                        step.getSkipCount());
            }

            if (jobExecution.getStatus() == BatchStatus.FAILED) {
                handleFailureCleanup(jobExecution);
            }
            log.info("======================================================================");
        } catch (Exception e) {
            // 리스너 내부 오류가 원본 Job 실행 상태를 덮어쓰지 않도록 격리
            log.error("[CommonJobExecutionListener] afterJob 후처리 중 오류 발생 (원본 Job 상태 유지)", e);
        }
    }

    /**
     * Job 실패 시 고착된 큐 상태 복구(RUNNING -> RETRY) 및 미완성 임시 파일 삭제
     */
    private void handleFailureCleanup(JobExecution jobExecution) {
        String jobName = jobExecution.getJobInstance().getJobName();
        String reason  = jobExecution.getAllFailureExceptions().stream()
                .findFirst()
                .map(ex -> ex.getClass().getSimpleName() + ": " + ex.getMessage())
                .orElse("BATCH_FAILED");

        int recovered = batchJdbc.sql("""
                UPDATE etl_collect_queue
                SET collect_status = 'RETRY',
                    fail_count     = fail_count + 1,
                    next_run_at    = NOW() + INTERVAL '10 minutes',
                    last_error     = :reason,
                    updated_at     = NOW()
                WHERE collect_status = 'RUNNING'
                """)
                .param("reason", "[" + jobName + "] " + reason)
                .update();

        if (recovered > 0) {
            log.warn("[FAILURE CLEANUP] 고착된 RUNNING 큐 {}건을 RETRY 상태로 복구했습니다.", recovered);
        }

        Object rawPaths = jobExecution.getExecutionContext().get(TEMP_FILE_PATHS_KEY);
        if (rawPaths instanceof List<?> paths) {
            for (Object pathObj : paths) {
                if (pathObj == null) continue;
                try {
                    Path target = Path.of(pathObj.toString());
                    if (Files.deleteIfExists(target)) {
                        log.warn("[FAILURE CLEANUP] 부분 생성 파일 삭제 완료: {}", target);
                    }
                } catch (Exception ex) {
                    log.error("[FAILURE CLEANUP] 파일 삭제 실패: {}", pathObj, ex);
                }
            }
        }
    }

    private long calculateElapsedMs(LocalDateTime start, LocalDateTime end) {
        if (start == null) return 0L;
        LocalDateTime effectiveEnd = (end != null) ? end : LocalDateTime.now();
        return Duration.between(start, effectiveEnd).toMillis();
    }
}
