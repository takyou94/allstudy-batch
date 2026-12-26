package com.allstudy.batch.job.translation;

import com.allstudy.batch.job.translation.TranslationModels.SentenceTranslationResult;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SentenceTranslationWriter implements ItemWriter<List<SentenceTranslationResult>> {

    private final JdbcClient studyJdbc;

    public SentenceTranslationWriter(@Qualifier("studyJdbcClient") JdbcClient studyJdbc) {
        this.studyJdbc = studyJdbc;
    }

    @Override
    public void write(Chunk<? extends List<SentenceTranslationResult>> chunk) {
        int upserts = 0;
        for (List<SentenceTranslationResult> batch : chunk) {
            for (SentenceTranslationResult item : batch) {
                upserts += studyJdbc.sql("""
                        INSERT INTO sentence_translations (
                            sentence_id, target_lang_code, translated_text,
                            source_code, is_verified, is_active
                        ) VALUES (
                            :sentenceId, :targetLang, :translatedText,
                            :sourceCode, FALSE, TRUE
                        )
                        ON CONFLICT (sentence_id, target_lang_code) DO UPDATE SET
                            translated_text = EXCLUDED.translated_text,
                            source_code     = EXCLUDED.source_code,
                            is_active       = TRUE,
                            updated_at      = NOW()
                        WHERE sentence_translations.is_verified = FALSE
                        """)
                        .param("sentenceId", item.sentenceId())
                        .param("targetLang", item.targetLang())
                        .param("translatedText", item.translatedText())
                        .param("sourceCode", TranslationModels.SOURCE_CODE)
                        .update();
            }
        }
        log.info("[SentenceTrWriter] 잔여 예문 번역 {}건 적재 완료", upserts);
    }
}