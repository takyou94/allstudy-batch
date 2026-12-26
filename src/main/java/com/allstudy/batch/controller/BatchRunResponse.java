package com.allstudy.batch.controller;

import java.time.LocalDateTime;
import org.springframework.batch.core.job.JobExecution;

/**
 * [수동 배치 실행 REST 응답 DTO]
 * - 실행된 Job 이름, Execution ID, 배치 상태(COMPLETED/FAILED), 시작·종료 시각을 클라이언트에 반환
 */
public record BatchRunResponse(
        String jobName,
        Long executionId,
        String status,
        String exitCode,
        LocalDateTime startTime,
        LocalDateTime endTime
) {
    public static BatchRunResponse from(JobExecution execution) {
        return new BatchRunResponse(
                execution.getJobInstance().getJobName(),
                execution.getId(),
                execution.getStatus().name(),
                execution.getExitStatus().getExitCode(),
                execution.getStartTime(),
                execution.getEndTime()
        );
    }
}