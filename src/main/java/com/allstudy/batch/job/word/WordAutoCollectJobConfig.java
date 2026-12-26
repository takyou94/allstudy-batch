package com.allstudy.batch.job.word;

import com.allstudy.batch.client.DatamuseClient;
import com.allstudy.batch.common.CommonJobExecutionListener;
import com.allstudy.batch.common.HashNormalizer;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * [Job 1 구성: wordAutoCollectJob]
 * - Step 0 (wordReferenceInitStep): Workflow/REST에서 넘긴 topic(및 선택 topicNameKo)을 기준으로
 *   DB(topic_i18n) 조회 -> 기본값 폴백 순서로 기준 데이터를 자동 초기화
 * - Step 1 (wordAutoCollectStep)  : Datamuse -> Free Dictionary -> Multi-DB 적재 + Unsplash 큐 등록
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class WordAutoCollectJobConfig {

    /** DB(topic_i18n)와 파라미터에 한글명이 없을 때만 사용하는 초기 기본 매핑 */
    private static final Map<String, String> DEFAULT_TOPIC_KO = Map.of(
            "travel", "여행·공항",
            "cafe", "카페·음료",
            "food", "음식·식당",
            "daily", "일상 생활",
            "business", "비즈니스"
    );

    private final WordAutoCollectReader reader;
    private final WordAutoCollectProcessor processor;
    private final WordAutoCollectWriter writer;

    @Bean
    public Job wordAutoCollectJob(
            JobRepository jobRepository,
            CommonJobExecutionListener commonJobExecutionListener,
            Step wordReferenceInitStep,
            Step wordAutoCollectStep) {
        return new JobBuilder("wordAutoCollectJob", jobRepository)
                .listener(commonJobExecutionListener)
                .start(wordReferenceInitStep)
                .next(wordAutoCollectStep)
                .build();
    }

    /** Step 0: 입력된 topic 기준 레지스트리·언어·주제(topics/topic_i18n) 자동 보장 */
    @Bean
    public Step wordReferenceInitStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx,
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc) {
        return new StepBuilder("wordReferenceInitStep", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    Map<String, Object> params = chunkContext.getStepContext().getJobParameters();

                    // 1) topic 파라미터 확인 (미입력 또는 공백 시 기본값 'travel')
                    String rawTopic = params.get("topic") != null ? params.get("topic").toString().trim() : "";
                    String topicCode = HashNormalizer.normalizeWord(rawTopic.isBlank() ? "travel" : rawTopic);

                    // 2) 선택 파라미터 topicNameKo 확인
                    String inputTopicKo = params.get("topicNameKo") != null
                            ? params.get("topicNameKo").toString().trim() : "";

                    // 3) 외부 API 레지스트리 및 언어 마스터 보장
                    batchJdbc.sql("""
                            INSERT INTO etl_source_registry (source_code, source_name, base_url, license_policy, is_enabled)
                            VALUES
                              ('DATAMUSE',  'Datamuse Word API',   'https://api.datamuse.com',             'PUBLIC_API',       TRUE),
                              ('FREE_DICT', 'Free Dictionary API', 'https://api.dictionaryapi.dev/api/v2', 'CC-BY-SA-3.0',     TRUE),
                              ('UNSPLASH',  'Unsplash Image API',  'https://api.unsplash.com',             'UNSPLASH_HOTLINK', TRUE)
                            ON CONFLICT (source_code) DO NOTHING
                            """).update();

                    studyJdbc.sql("""
                            INSERT INTO languages (lang_code, bcp47_default, name_native, name_en, script_code)
                            VALUES
                              ('en', 'en-US', 'English', 'English', 'Latn'),
                              ('ko', 'ko-KR', '한국어',  'Korean',  'Hang')
                            ON CONFLICT (lang_code) DO NOTHING
                            """).update();

                    // 4) DB(topic_i18n)에 기존 한글명이 있는지 조회
                    String existingDbKo = studyJdbc.sql("""
                            SELECT ti.name
                            FROM topics t
                            JOIN topic_i18n ti ON ti.topic_id = t.topic_id
                            WHERE t.topic_code = :code
                              AND ti.ui_lang_code = 'ko'
                            """)
                            .param("code", topicCode)
                            .query(String.class)
                            .optional()
                            .orElse(null);

                    // 한글명 우선순위: 직접 입력값 > DB 기존값 > 기본 매핑 > 영문 코드
                    String topicNameKo;
                    if (!inputTopicKo.isBlank()) {
                        topicNameKo = inputTopicKo;
                    } else if (existingDbKo != null && !existingDbKo.isBlank()) {
                        topicNameKo = existingDbKo;
                    } else {
                        topicNameKo = DEFAULT_TOPIC_KO.getOrDefault(topicCode, topicCode);
                    }
                    String topicNameEn = Character.toUpperCase(topicCode.charAt(0)) + topicCode.substring(1);

                    // 5) topics / topic_i18n UPSERT (직접 입력한 한글명이 있으면 최신값으로 갱신)
                    Long topicId = studyJdbc.sql("""
                            INSERT INTO topics (topic_code, depth, display_order, record_status, created_by, updated_by)
                            VALUES (:code, 1, 10, 'ACTIVE', 'wordAutoCollectJob', 'wordAutoCollectJob')
                            ON CONFLICT (topic_code) DO UPDATE SET updated_at = NOW()
                            RETURNING topic_id
                            """).param("code", topicCode).query(Long.class).single();

                    studyJdbc.sql("""
                            INSERT INTO topic_i18n (topic_id, ui_lang_code, name)
                            VALUES (:topicId, 'ko', :ko), (:topicId, 'en', :en)
                            ON CONFLICT (topic_id, ui_lang_code) DO UPDATE SET
                                name       = EXCLUDED.name,
                                updated_at = NOW()
                            """)
                            .param("topicId", topicId)
                            .param("ko", topicNameKo)
                            .param("en", topicNameEn)
                            .update();

                    log.info("[ReferenceInit] 주제 준비 완료 - topicCode={}, ko='{}', en='{}'",
                            topicCode, topicNameKo, topicNameEn);
                    return RepeatStatus.FINISHED;
                }, studyTx)
                .build();
    }

    /** Step 1: 5건 단위 Chunk로 외부 API 수집 -> 정제 -> DB 적재 수행 */
    @Bean
    public Step wordAutoCollectStep(
            JobRepository jobRepository,
            @Qualifier("studyTransactionManager") PlatformTransactionManager studyTx) {
        return new StepBuilder("wordAutoCollectStep", jobRepository)
                .<DatamuseClient.WordSeed, CollectedWordBundle>chunk(5)
                .transactionManager(studyTx)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                .build();
    }
}