package com.allstudy.batch;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * [배치 애플리케이션 메인 진입점]
 * - CLI(CronJob) 모드(web-application-type=none): 배치 완료 즉시 종료 코드(0/1)를 OS·K8s에 반환하고 프로세스 종료
 * - WEB(수동 REST) 모드(web-application-type=servlet): 프로세스를 종료하지 않고 8091 포트로 요청 대기
 * - AllstudyBatchApplication.java — 듀얼 모드 대응
 */
@SpringBootApplication
public class AllstudyBatchApplication {

    // # web-application-type=none일 때만 System.exit()
    public static void main(String[] args) {
        ConfigurableApplicationContext context =
                SpringApplication.run(AllstudyBatchApplication.class, args);

        String webType = context.getEnvironment()
                .getProperty("spring.main.web-application-type", "none");

        // CLI(CronJob) 모드에서만 종료 코드 반환 후 프로세스 종료
        if ("none".equalsIgnoreCase(webType)) {
            int exitCode = SpringApplication.exit(context);
            System.exit(exitCode);
        }
    }
}