package com.allstudy.batch.repository.word.reference;

import java.util.Optional;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * [Job 1 Step 0 전담 Repository]
 * - 배치 실행 전 필요한 기준 데이터(외부 API 레지스트리, 언어, 주제) 조회 및 저장
 */
@Repository
public class WordReferenceRepository {

    private final JdbcClient studyJdbc;
    private final JdbcClient batchJdbc;
    private final String datamuseUrl;
    private final String freeDictUrl;

    public WordReferenceRepository(
            @Qualifier("studyJdbcClient") JdbcClient studyJdbc,
            @Qualifier("batchJdbcClient") JdbcClient batchJdbc,
            @Value("${app.external-api.datamuse-url}") String datamuseUrl,
            @Value("${app.external-api.free-dict-url}") String freeDictUrl) {
        this.studyJdbc = studyJdbc;
        this.batchJdbc = batchJdbc;
        this.datamuseUrl = datamuseUrl;
        this.freeDictUrl = freeDictUrl;
    }

    /** [all_batch] 외부 API 소스 레지스트리 등록 보장 */
    public void ensureSourceRegistry() {
        batchJdbc.sql("""
                INSERT INTO etl_source_registry (source_code, source_name, base_url, license_policy, is_enabled)
                VALUES
                  ('DATAMUSE',  'Datamuse Word API',   :datamuseUrl, 'PUBLIC_API',   TRUE),
                  ('FREE_DICT', 'Free Dictionary API', :freeDictUrl, 'CC-BY-SA-3.0', TRUE)
                ON CONFLICT (source_code) DO NOTHING
                """)
                .param("datamuseUrl", datamuseUrl)
                .param("freeDictUrl", freeDictUrl)
                .update();
    }

    /** [all_study] 기본 언어(en, ko) 마스터 보장 */
    public void ensureBaseLanguages() {
        studyJdbc.sql("""
                INSERT INTO languages (lang_code, bcp47_default, name_native, name_en, script_code)
                VALUES
                  ('en', 'en-US', 'English', 'English', 'Latn'),
                  ('ko', 'ko-KR', '한국어',  'Korean',  'Hang')
                ON CONFLICT (lang_code) DO NOTHING
                """).update();
    }

    /** [all_study] DB에 이미 등록된 주제의 한글명 조회 */
    public Optional<String> findTopicNameKo(String topicCode) {
        return studyJdbc.sql("""
                SELECT ti.name
                FROM topics t
                JOIN topic_i18n ti ON ti.topic_id = t.topic_id
                WHERE t.topic_code = :code
                  AND t.record_status = 'ACTIVE'
                  AND ti.ui_lang_code = 'ko'
                """)
                .param("code", topicCode)
                .query(String.class)
                .optional();
    }

    /** [all_study] 주제(topics) 및 다국어 이름(topic_i18n) 저장/갱신 */
    public void upsertTopic(String topicCode, String topicNameKo, String topicNameEn) {
        Long topicId = studyJdbc.sql("""
                INSERT INTO topics (topic_code, depth, display_order, record_status, created_by, updated_by)
                VALUES (:code, 1, 10, 'ACTIVE', 'wordAutoCollectJob', 'wordAutoCollectJob')
                ON CONFLICT (topic_code) DO UPDATE SET updated_at = NOW()
                RETURNING topic_id
                """)
                .param("code", topicCode)
                .query(Long.class)
                .single();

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
    }
}