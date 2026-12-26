package com.allstudy.batch.client;

import com.allstudy.batch.job.translation.TranslationModels.SenseTarget;
import com.allstudy.batch.job.translation.TranslationModels.SentenceTarget;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
public class GeminiTranslationClient {

    private static final String CODE_FENCE = "`".repeat(3);

    private final RestClient restClient;
    private final ObjectMapper objectMapper;
    private final String model;
    private final String apiKey;

    public GeminiTranslationClient(
            @Qualifier("geminiRestClient") RestClient restClient,
            ObjectMapper objectMapper,
            @Value("${app.external-api.gemini-model:gemini-3.5-flash-lite}") String model,
            @Value("${app.external-api.gemini-api-key:}") String apiKey) {
        this.restClient = restClient;
        this.objectMapper = objectMapper;
        this.model = model;
        this.apiKey = apiKey;
    }

    /** 무료 티어 분당/일일 한도(HTTP 429) 도달 시 발생 — 배치 안전 조기 종료 신호 */
    public static class QuotaExceededException extends RuntimeException {
        public QuotaExceededException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public record RawSenseTranslation(Long senseId, String glossText, String usageNote, String exampleKo) {}
    public record RawSentenceTranslation(Long sentenceId, String translatedText) {}

    private record SensePromptItem(
            Long senseId,
            String headword,
            String partOfSpeech,
            String topic,
            String definition,
            String example
    ) {}

    private record SentencePromptItem(
            Long sentenceId,
            String sentence,
            String contextWord,
            String contextPos,
            String contextDefinition
    ) {}

    private record GeminiRequest(
            Map<String, Object> generationConfig,
            List<GeminiContent> contents
    ) {}

    private record GeminiContent(List<GeminiPart> parts) {}

    private record GeminiPart(String text) {}

    /** Step 1: 최대 5건의 단어 의미 + 대표 예문을 문맥째 JSON 배열로 번역 */
    public List<RawSenseTranslation> translateSenseBatch(List<SenseTarget> targets, String targetLang) {
        ensureApiKeyConfigured();
        if (targets == null || targets.isEmpty()) return List.of();

        List<SensePromptItem> itemsPayload = new ArrayList<>();
        for (SenseTarget t : targets) {
            itemsPayload.add(new SensePromptItem(
                    t.senseId(),
                    t.headword(),
                    t.partOfSpeech(),
                    t.topicCode() != null ? t.topicCode() : "",
                    t.definitionOrigin(),
                    t.primaryExample() != null ? t.primaryExample() : ""
            ));
        }

        String langName = langDisplayName(targetLang);
        String prompt = """
                You are a professional English-to-%s lexicographer building a language-learning dictionary app.
                Translate every item accurately according to its exact partOfSpeech, topic, and English definition.

                Strict rules:
                1. Return ONLY a JSON array matching every input item by "senseId".
                2. "glossText": Concise, natural modern %s dictionary meaning(s) for a flashcard (1 to 3 core meanings separated by ", ", max 40 chars). Match the partOfSpeech strictly (e.g., VERB ends in ~하다/가다, NOUN is a natural noun phrase). Avoid awkward literal translations or unnatural loanwords. Do NOT write a verbose sentence translation of the definition.
                3. "usageNote": REQUIRED for every item (never leave empty). Write one concise learner-friendly nuance, register, or usage tip in %s (15 to 100 chars). Use plain text only—do NOT use markdown, backticks (`), curly braces ({}), or square brackets ([]).
                4. "exampleKo": Natural, idiomatic %s translation of "example" matching the sense context. If "example" is empty, return "".
                5. Output schema per element: {"senseId": number, "glossText": string, "usageNote": string, "exampleKo": string}

                Input JSON:
                %s
                """.formatted(langName, langName, langName, langName, objectMapper.writeValueAsString(itemsPayload));

        JsonNode arrayNode = callGeminiJson(prompt);
        List<RawSenseTranslation> results = new ArrayList<>();
        if (arrayNode.isArray()) {
            for (JsonNode n : arrayNode) {
                long id = n.path("senseId").asLong(-1L);
                if (id <= 0) continue;
                results.add(new RawSenseTranslation(
                        id,
                        n.path("glossText").asString("").trim(),
                        n.path("usageNote").asString("").trim(),
                        n.path("exampleKo").asString("").trim()
                ));
            }
        }
        return results;
    }

    /** Step 2: 잔여 영문 예문(최대 5건)을 원어 단어·의미 문맥과 함께 번역 */
    public List<RawSentenceTranslation> translateSentenceBatch(List<SentenceTarget> targets, String targetLang) {
        ensureApiKeyConfigured();
        if (targets == null || targets.isEmpty()) return List.of();

        List<SentencePromptItem> itemsPayload = new ArrayList<>();
        for (SentenceTarget t : targets) {
            itemsPayload.add(new SentencePromptItem(
                    t.sentenceId(),
                    t.content(),
                    t.headword() != null ? t.headword() : "",
                    t.partOfSpeech() != null ? t.partOfSpeech() : "",
                    t.definitionOrigin() != null ? t.definitionOrigin() : ""
            ));
        }

        String langName = langDisplayName(targetLang);
        String prompt = """
                You are a professional English-to-%s translator for a language-learning app.
                Translate each English sentence into natural, idiomatic %s using the provided word/definition context.

                Strict rules:
                1. Return ONLY a JSON array matching the input items by "sentenceId".
                2. "translatedText": Natural %s sentence translation (no explanations, no English echoed back).
                3. Output schema per element: {"sentenceId": number, "translatedText": string}

                Input JSON:
                %s
                """.formatted(langName, langName, langName, objectMapper.writeValueAsString(itemsPayload));

        JsonNode arrayNode = callGeminiJson(prompt);
        List<RawSentenceTranslation> results = new ArrayList<>();
        if (arrayNode.isArray()) {
            for (JsonNode n : arrayNode) {
                long id = n.path("sentenceId").asLong(-1L);
                if (id <= 0) continue;
                results.add(new RawSentenceTranslation(
                        id,
                        n.path("translatedText").asString("").trim()
                ));
            }
        }
        return results;
    }

    private JsonNode callGeminiJson(String promptText) {
        GeminiRequest requestBody = new GeminiRequest(
                Map.of(
                        "responseMimeType", "application/json",
                        "temperature", 0.15
                ),
                List.of(new GeminiContent(List.of(new GeminiPart(promptText))))
        );

        try {
            String rawResponse = restClient.post()
                    .uri("/v1beta/models/{model}:generateContent", model)
                    .body(requestBody)
                    .retrieve()
                    .body(String.class);

            if (rawResponse == null || rawResponse.isBlank()) {
                throw new IllegalStateException("Gemini API가 빈 응답을 반환했습니다.");
            }

            JsonNode root = objectMapper.readTree(rawResponse);
            JsonNode parts = root.path("candidates").path(0).path("content").path("parts");

            String textPayload = "";
            if (parts.isArray()) {
                for (JsonNode part : parts) {
                    if (part.path("thought").asBoolean(false)) continue;
                    String candidate = part.path("text").asString("");
                    if (!candidate.isBlank()) {
                        textPayload = candidate;
                        break;
                    }
                }
            }

            if (textPayload.isBlank()) {
                log.warn("[Gemini] 응답 텍스트 추출 실패 - raw={}", rawResponse);
                return objectMapper.createArrayNode();
            }

            String cleaned = stripCodeFence(textPayload);
            try {
                return objectMapper.readTree(cleaned);
            } catch (Exception parseEx) {
                log.warn("[Gemini] JSON 파싱 실패 - payload={}", cleaned, parseEx);
                return objectMapper.createArrayNode();
            }
        } catch (HttpClientErrorException e) {
            if (e.getStatusCode().value() == 429) {
                throw new QuotaExceededException("Gemini API 한도 초과(HTTP 429): " + e.getResponseBodyAsString(), e);
            }
            throw e;
        }
    }

    private String stripCodeFence(String text) {
        String trimmed = text.trim();
        if (trimmed.startsWith(CODE_FENCE)) {
            int firstNewline = trimmed.indexOf('\n');
            int lastFence = trimmed.lastIndexOf(CODE_FENCE);
            if (firstNewline > 0 && lastFence > firstNewline) {
                return trimmed.substring(firstNewline + 1, lastFence).trim();
            }
        }
        return trimmed;
    }

    private void ensureApiKeyConfigured() {
        if (apiKey == null || apiKey.isBlank()) {
            throw new IllegalStateException("GEMINI_API_KEY가 설정되지 않았습니다. (.env.batch 또는 K8s Secret 확인)");
        }
    }

    private String langDisplayName(String langCode) {
        return switch (langCode.toLowerCase(Locale.ROOT)) {
            case "ko" -> "Korean";
            case "ja" -> "Japanese";
            case "zh" -> "Chinese";
            default -> langCode;
        };
    }
}