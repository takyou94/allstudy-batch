package com.allstudy.batch.repository.common;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [배치 공통 실패 복구 Repository]
 * - all_batch.etl_collect_queue에서 RUNNING 상태로 고착된 작업을 RETRY로 복구
 */
@Repository
public class BatchQueueRecoveryRepository {

    private final JdbcClient batchJdbc;

    public BatchQueueRecoveryRepository(@Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        this.batchJdbc = batchJdbc;
    }

    /** RUNNING 상태로 멈춘 큐 작업을 RETRY 상태로 되돌리고 복구 건수 반환 */
    public int recoverStuckRunningTasks(String reason) {
        return batchJdbc.sql("""
                UPDATE etl_collect_queue
                SET collect_status = 'RETRY',
                    fail_count     = fail_count + 1,
                    next_run_at    = NOW() + INTERVAL '10 minutes',
                    last_error     = :reason,
                    updated_at     = NOW()
                WHERE collect_status = 'RUNNING'
                """)
                .param("reason", reason)
                .update();
    }
}