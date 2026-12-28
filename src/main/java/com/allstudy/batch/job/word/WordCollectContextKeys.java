package com.allstudy.batch.job.word;

/**
 * [wordAutoCollectJob Step 간 공유 ExecutionContext 키 및 종료 코드 상수]
 */
public final class WordCollectContextKeys {

    private WordCollectContextKeys() {}

    public static final String DATAMUSE_POOL_SIZE = "datamusePoolSize";
    public static final String INITIAL_REMAINING_COUNT = "initialRemainingCount";
    public static final String SKIP_COLLECT_EXIT_CODE = "SKIP_COLLECT";
    public static final String DEFAULT_TARGET_LANG = "ko";
}