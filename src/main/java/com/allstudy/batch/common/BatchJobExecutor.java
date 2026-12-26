package com.allstudy.batch.common;

// Job Bean 조회 + run.id 주입 + JobOperator.start() 공통 서비스

import java.util.Map;
import java.util.regex.Pattern;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Service;

/**
 * [CLI · REST 공통 배치 Job 실행 서비스]
 * - Job Bean 이름으로 스프링 컨테이너에서 Job 객체를 조회
 * - 전달받은 파라미터의 타입(Long / Double / String)을 자동 추론하여 Job Parameter 생성
 * - 매 실행마다 run.id(현재 밀리초)를 자동 주입하여 동일 파라미터 재실행 시에도 새 JobInstance 보장
 **/
@Slf4j
@Service
@RequiredArgsConstructor
public class BatchJobExecutor {

    private static final Pattern INTEGER_PATTERN = Pattern.compile("^-?(0|[1-9]\\d*)$");
    private static final Pattern DECIMAL_PATTERN = Pattern.compile("^-?\\d+\\.\\d+$");

    private final ApplicationContext applicationContext;
    private final JobOperator jobOperator;

    /** 지정한 이름의 Job Bean을 찾아 파라미터와 함께 실행하고 실행 결과(JobExecution)를 반환 */
    public JobExecution run(String jobName, Map<String, Object> rawParams) {
        if (jobName == null || jobName.isBlank() || "NONE".equalsIgnoreCase(jobName)) {
            throw new IllegalArgumentException("실행할 Job 이름이 지정되지 않았습니다. (--job.name=<jobBeanName>)");
        }

        // 실행할 Job 이름 가져오기
        Job job = applicationContext.getBean(jobName, Job.class);
        JobParameters jobParameters = buildParameters(rawParams);

        try {
            return jobOperator.start(job, jobParameters);
        } catch (Exception e) {
            throw new IllegalArgumentException("배치 Job 실행 중 예외 발생: jobName=" + jobName, e);
        }
    }

    /** run.id를 기본 포함하고, 나머지 key-value 맵을 Spring Batch JobParameter로 변환 */
    private JobParameters buildParameters(Map<String, Object> rawParams) {
        JobParametersBuilder builder = new JobParametersBuilder();
        builder.addLong("run.id", System.currentTimeMillis());

        if (rawParams != null) {
            rawParams.forEach((key, value) -> {
                if (key == null || key.isBlank() || value == null || "run.id".equals(key)) {
                    return;
                }
                addTypedParameter(builder, key, value);
            });
        }
        return builder.toJobParameters();
    }

    /** 문자열/숫자 값을 검사하여 Long -> Double -> String 순으로 타입을 추론해 파라미터 등록 */
    private void addTypedParameter(JobParametersBuilder builder, String key, Object value) {
        if (value instanceof Long l) {
            builder.addLong(key, l);
        } else if (value instanceof Integer i) {
            builder.addLong(key, i.longValue());
        } else if (value instanceof Double d) {
            builder.addDouble(key, d);
        } else if (value instanceof Number n) {
            builder.addDouble(key, n.doubleValue());
        } else {
            String str = value.toString().trim();
            if (INTEGER_PATTERN.matcher(str).matches()) {
                try {
                    builder.addLong(key, Long.parseLong(str));
                    return;
                } catch (NumberFormatException ignored) {
                    // Long 범위 초과 시 문자열로 안전 폴백
                }
            } else if (DECIMAL_PATTERN.matcher(str).matches()) {
                try {
                    builder.addDouble(key, Double.parseDouble(str));
                    return;
                } catch (NumberFormatException ignored) {
                    // Double 범위 초과 시 문자열로 안전 폴백
                }
            }
            builder.addString(key, str);
        }
    }
}
