package com.allstudy.batch.job.translation;

import java.util.regex.Pattern;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * [번역 결과 품질 게이트]
 * - 영문 원문 잔존, 한글 누락, 깨진 JSON/마크다운 문자가 DB에 적재되는 것을 사전 차단
 */
@Slf4j
@Component
public class TranslationQualityValidator {

    private static final Pattern HANGUL_PATTERN = Pattern.compile("[가-힣]");
    private static final Pattern BAD_ARTIFACT_PATTERN = Pattern.compile("[{}\\[\\]`]|(?i)\\b(null|undefined|error)\\b");

    /** 단어장 핵심 뜻(gloss_text) 품질 검증 */
    public boolean isValidGloss(String glossText, String originalHeadword, String originalDef, String targetLang) {
        if (glossText == null || glossText.isBlank()) return false;
        String trimmed = glossText.trim();
        if (trimmed.length() > 120) return false;
        if (BAD_ARTIFACT_PATTERN.matcher(trimmed).find()) return false;
        if (originalHeadword != null && trimmed.equalsIgnoreCase(originalHeadword.trim())) return false;
        if (originalDef != null && trimmed.equalsIgnoreCase(originalDef.trim())) return false;

        if ("ko".equalsIgnoreCase(targetLang)) {
            return HANGUL_PATTERN.matcher(trimmed).find();
        }
        return true;
    }

    /** 학습자용 뉘앙스 팁(usage_note) 정제 — 백틱은 안전 치환하고 기준 미달 시 warn 로그 후 null 반환 */
    public String sanitizeUsageNote(String usageNote, String targetLang) {
        if (usageNote == null || usageNote.isBlank()) return null;
        String trimmed = usageNote.replace("`", "'").trim();
        if (trimmed.length() > 300 || BAD_ARTIFACT_PATTERN.matcher(trimmed).find()) {
            log.warn("[QualityGate] usage_note 제외(형식/길이 미달) - raw='{}'", usageNote);
            return null;
        }
        if ("ko".equalsIgnoreCase(targetLang) && !HANGUL_PATTERN.matcher(trimmed).find()) {
            log.warn("[QualityGate] usage_note 제외(한글 누락) - raw='{}'", usageNote);
            return null;
        }
        return trimmed;
    }

    /** 예문 번역(translated_text) 품질 검증 */
    public boolean isValidSentenceTranslation(String translatedText, String originalSentence, String targetLang) {
        if (translatedText == null || translatedText.isBlank()) return false;
        String trimmed = translatedText.trim();
        if (trimmed.length() < 2 || trimmed.length() > 600) return false;
        if (BAD_ARTIFACT_PATTERN.matcher(trimmed).find()) return false;
        if (originalSentence != null && trimmed.equalsIgnoreCase(originalSentence.trim())) return false;

        if ("ko".equalsIgnoreCase(targetLang)) {
            return HANGUL_PATTERN.matcher(trimmed).find();
        }
        return true;
    }
}