package com.hmkcode.mq.config;

import jakarta.jms.ConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.jms.DefaultJmsListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.config.DefaultJmsListenerContainerFactory;
import org.springframework.jms.core.JmsTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * JMS / ActiveMQ configuration.
 *
 * <p>Spring Boot auto-configures a {@link ConnectionFactory} and a default
 * {@link JmsTemplate} from {@code application.properties}. This class only
 * adds the things that need explicit tuning:
 * <ul>
 *   <li>A {@link JmsTemplate} with a short receive-timeout so the drain loop
 *       returns quickly when the queue is empty.</li>
 *   <li>Ensures the output directory exists at startup.</li>
 * </ul>
 */
@Configuration
public class MqConfig {

    private static final Logger log = LoggerFactory.getLogger(MqConfig.class);

    @Value("${app.mq.receive-timeout-ms:500}")
    private long receiveTimeoutMs;

    @Value("${app.output.directory:/tmp/mq-messages}")
    private String outputDirectory;

    /**
     * Override the auto-configured {@link JmsTemplate} to set a short
     * {@code receiveTimeout}.  The drain loop in {@code MqReaderService}
     * calls {@code receive()} repeatedly; returning {@code null} quickly when
     * the queue is empty avoids unnecessary blocking.
     */
    @Bean
    public JmsTemplate jmsTemplate(ConnectionFactory connectionFactory) {
        JmsTemplate template = new JmsTemplate(connectionFactory);
        template.setReceiveTimeout(receiveTimeoutMs);
        return template;
    }

    /**
     * Ensure the output directory exists.  Runs once at context startup,
     * before any scheduled trigger fires.
     */
    @Bean
    public Path outputDirectoryPath() {
        Path dir = Paths.get(outputDirectory);
        try {
            Files.createDirectories(dir);
            log.info("Output directory ready: {}", dir.toAbsolutePath());
        } catch (Exception e) {
            throw new IllegalStateException("Cannot create output directory: " + dir, e);
        }
        return dir;
    }
}
