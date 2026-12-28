package com.allstudy.batch.common;

import com.allstudy.batch.repository.common.BatchQueueRecoveryRepository;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.stereotype.Component;

/**
 * [배치 시작·종료 공통 리스너]
 * - beforeJob: 실행 Job 정보 및 전달된 파라미터 배너 로그 출력
 * - afterJob : 총 소요시간 및 Step별 처리 통계 출력
 * - FAILED 시: 고착된 RUNNING 큐 복구(Repository 위임) + 부분 생성 임시 파일 정리
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CommonJobExecutionListener implements JobExecutionListener {

    /** 추후 파일 생성 배치에서 임시 파일 경로를 JobExecutionContext에 기록할 때 사용하는 키 */
    public static final String TEMP_FILE_PATHS_KEY = "tempFilePaths";

    private final BatchQueueRecoveryRepository queueRecoveryRepository;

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
            log.error("[CommonJobExecutionListener] afterJob 후처리 중 오류 발생 (원본 Job 상태 유지)", e);
        }
    }

    /** Job 실패 시 고착된 큐 복구 및 미완성 임시 파일 삭제 */
    private void handleFailureCleanup(JobExecution jobExecution) {
        String jobName = jobExecution.getJobInstance().getJobName();
        String reason = jobExecution.getAllFailureExceptions().stream()
                .findFirst()
                .map(ex -> ex.getClass().getSimpleName() + ": " + ex.getMessage())
                .orElse("BATCH_FAILED");

        int recovered = queueRecoveryRepository.recoverStuckRunningTasks("[" + jobName + "] " + reason);
        if (recovered > 0) {
            log.warn("[FAILURE CLEANUP] 고착된 RUNNING 큐 {}건을 RETRY 상태로 복구했습니다.", recovered);
        }

        cleanupTempFiles(jobExecution.getExecutionContext().get(TEMP_FILE_PATHS_KEY));
    }

    private void cleanupTempFiles(Object rawPaths) {
        if (!(rawPaths instanceof List<?> paths)) {
            return;
        }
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

    private long calculateElapsedMs(LocalDateTime start, LocalDateTime end) {
        if (start == null) return 0L;
        LocalDateTime effectiveEnd = (end != null) ? end : LocalDateTime.now();
        return Duration.between(start, effectiveEnd).toMillis();
    }
}