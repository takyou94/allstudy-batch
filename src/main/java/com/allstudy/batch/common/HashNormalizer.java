package com.allstudy.batch.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.text.Normalizer;
import java.util.HexFormat;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * [텍스트 정규화 및 중복 차단 해시 유틸리티]
 * - NFKC, URL 보정, SHA-256, 하이라이트 추출
 * - DB의 UNIQUE 제약(normalized_headword, sense_hash, content_hash, asset_url_hash)과 1:1 대응
 * - 외부 API 응답이 여러 번 들어와도 동일한 단어·뜻·예문·URL이 중복 적재되지 않도록 표준화
 */
public class HashNormalizer {

    private HashNormalizer() {}

    /** NFKC 정규화 + 앞뒤 공백 제거 + 연속 공백 1칸 통일 + 소문자 변환 */
    public static String normalizeWord(String text) {
        return Normalizer.normalize(text, Normalizer.Form.NFKC)
                .trim()
                .replaceAll("\\s+", " ")
                .toLowerCase(Locale.ROOT);
    }

    /** 외부 API에서 '//'로 시작하는 오디오/이미지 URL에 'https:' 프로토콜 자동 보정 */
    public static String normalizeUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) return null;
        String trimmed = rawUrl.trim();
        if (trimmed.startsWith("//")) return "https:" + trimmed;
        return trimmed.startsWith("http://") || trimmed.startsWith("https://") ? trimmed : null;
    }

    /** 입력 문자열의 SHA-256 64자리 16진수 해시 계산 */
    public static String sha256(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 계산 실패", e);
        }
    }

    /** word_senses.sense_hash 용: 원어 정의 정규화 후 문장부호 제거 -> SHA-256 */
    public static String senseHash(String definitionOrigin) {
        String normalized = normalizeWord(definitionOrigin).replaceAll("[.!?]+$", "");
        return sha256(normalized);
    }

    /** sentences.content_hash 용: 예문 정규화 후 따옴표·문장부호 제거 -> SHA-256 */
    public static String sentenceHash(String sentence) {
        String normalized = normalizeWord(sentence).replaceAll("[.!?\"'`]+$", "");
        return sha256(normalized);
    }

    /** sentences.word_count 용: 예문 내 단어 개수 계산 */
    public static short countWords(String sentence) {
        if (sentence == null || sentence.isBlank()) return 1;
        return (short) Math.max(1, sentence.trim().split("\\s+").length);
    }

    /** sense_sentences.matched_form 용: UI 하이라이트를 위해 예문 속 실제 활용형(복수·과거형 등) 추출 */
    public static String findMatchedForm(String sentence, String headword) {
        if (sentence == null || headword == null || headword.isBlank()) return null;
        String escaped = Pattern.quote(headword.trim());
        Pattern p = Pattern.compile("\\b(" + escaped + "[a-zA-Z]*)\\b", Pattern.CASE_INSENSITIVE);
        Matcher m = p.matcher(sentence);
        return m.find() ? m.group(1) : headword;
    }
}
