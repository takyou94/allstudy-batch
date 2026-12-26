package com.allstudy.batch.job.translation;

import com.allstudy.batch.job.translation.TranslationModels.SenseTranslationResult;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SenseTranslationWriter implements ItemWriter<List<SenseTranslationResult>> {

    private final JdbcClient studyJdbc;

    public SenseTranslationWriter(@Qualifier("studyJdbcClient") JdbcClient studyJdbc) {
        this.studyJdbc = studyJdbc;
    }

    @Override
    public void write(Chunk<? extends List<SenseTranslationResult>> chunk) {
        int senseUpserts = 0;
        int sentenceUpserts = 0;

        for (List<SenseTranslationResult> batch : chunk) {
            for (SenseTranslationResult item : batch) {
                senseUpserts += studyJdbc.sql("""
                        INSERT INTO sense_translations (
                            sense_id, target_lang_code, gloss_text, usage_note,
                            source_code, is_verified, is_active
                        ) VALUES (
                            :senseId, :targetLang, :glossText, :usageNote,
                            :sourceCode, FALSE, TRUE
                        )
                        ON CONFLICT (sense_id, target_lang_code) DO UPDATE SET
                            gloss_text  = EXCLUDED.gloss_text,
                            usage_note  = EXCLUDED.usage_note,
                            source_code = EXCLUDED.source_code,
                            is_active   = TRUE,
                            updated_at  = NOW()
                        WHERE sense_translations.is_verified = FALSE
                        """)
                        .param("senseId", item.senseId())
                        .param("targetLang", item.targetLang())
                        .param("glossText", item.glossText())
                        .param("usageNote", item.usageNote())
                        .param("sourceCode", TranslationModels.SOURCE_CODE)
                        .update();

                if (item.primarySentenceId() != null && item.exampleTranslatedText() != null) {
                    sentenceUpserts += studyJdbc.sql("""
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
                            .param("sentenceId", item.primarySentenceId())
                            .param("targetLang", item.targetLang())
                            .param("translatedText", item.exampleTranslatedText())
                            .param("sourceCode", TranslationModels.SOURCE_CODE)
                            .update();
                }
            }
        }
        log.info("[SenseTrWriter] DB 적재 완료 - 의미 번역 {}건, 동시 대표예문 번역 {}건",
                senseUpserts, sentenceUpserts);
    }
}