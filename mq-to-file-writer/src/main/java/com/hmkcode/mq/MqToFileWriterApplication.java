package com.hmkcode.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Spring Boot entry point.
 *
 * {@code @EnableScheduling} activates the {@code @Scheduled} annotation used
 * by {@link com.hmkcode.mq.scheduler.MqScheduler}.
 */
@SpringBootApplication
@EnableScheduling
public class MqToFileWriterApplication {

    private static final Logger log = LoggerFactory.getLogger(MqToFileWriterApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(MqToFileWriterApplication.class, args);
        log.info("MQ-to-File-Writer started successfully.");
    }
}
