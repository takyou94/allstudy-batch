package com.allstudy.batch.job.translation;

import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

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

    /** 학습자용 뉘앙스 팁(usage_note) 정제 — 기준 미달 시 null 반환(핵심 뜻 적재는 유지) */
    public String sanitizeUsageNote(String usageNote, String targetLang) {
        if (usageNote == null || usageNote.isBlank()) return null;
        String trimmed = usageNote.replace("`", "'").trim(); // 백틱을 작은따옴표로 안전 치환
        if (trimmed.length() > 300 || BAD_ARTIFACT_PATTERN.matcher(trimmed).find()) return null;
        if ("ko".equalsIgnoreCase(targetLang) && !HANGUL_PATTERN.matcher(trimmed).find()) return null;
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