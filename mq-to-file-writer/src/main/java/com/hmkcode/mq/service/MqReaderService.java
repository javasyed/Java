package com.hmkcode.mq.service;

import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Drains all pending messages from the configured queue and writes each one
 * to its own file in the output directory.
 *
 * <h3>Drain strategy</h3>
 * {@link JmsTemplate#receive(String)} blocks for at most
 * {@code app.mq.receive-timeout-ms} milliseconds then returns {@code null}
 * when no message is available.  The loop stops on the first {@code null},
 * which means the queue is empty (or became empty while draining).
 *
 * <h3>File naming</h3>
 * Each file is named:
 * <pre>message-{yyyyMMdd-HHmmss}-{uuid}.txt</pre>
 * The timestamp + UUID combination guarantees uniqueness even if two
 * messages arrive within the same second.
 */
@Service
public class MqReaderService {

    private static final Logger log = LoggerFactory.getLogger(MqReaderService.class);
    private static final DateTimeFormatter FILE_TS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

    private final JmsTemplate jmsTemplate;
    private final Path outputDirectory;

    @Value("${app.mq.queue-name}")
    private String queueName;

    public MqReaderService(JmsTemplate jmsTemplate, Path outputDirectory) {
        this.jmsTemplate = jmsTemplate;
        this.outputDirectory = outputDirectory;
    }

    /**
     * Drain the queue and persist every message as a separate file.
     *
     * @return number of messages written in this run
     */
    public int drainAndWrite() {
        AtomicInteger count = new AtomicInteger(0);

        log.info("Starting drain of queue '{}'", queueName);

        while (true) {
            Message message = jmsTemplate.receive(queueName);

            if (message == null) {
                // Queue is empty – stop the drain loop
                break;
            }

            try {
                String body = extractBody(message);
                writeToFile(body, message.getJMSMessageID());
                count.incrementAndGet();
            } catch (Exception e) {
                log.error("Failed to process message – skipping. JMSMessageID={}",
                        safeMessageId(message), e);
            }
        }

        log.info("Drain complete. Messages written: {}", count.get());
        return count.get();
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    /**
     * Extract the string body from a JMS {@link Message}.
     * Handles {@link TextMessage} natively; falls back to {@code toString()}
     * for other types (e.g. {@code BytesMessage}, {@code ObjectMessage}).
     */
    private String extractBody(Message message) throws Exception {
        if (message instanceof TextMessage textMessage) {
            return textMessage.getText();
        }
        // Fallback: use toString() – covers BytesMessage, MapMessage, etc.
        log.warn("Unexpected message type: {}. Using toString() as body.", message.getClass().getSimpleName());
        return message.toString();
    }

    /**
     * Write {@code content} to a uniquely named file in {@link #outputDirectory}.
     * File name pattern: {@code message-yyyyMMdd-HHmmss-<uuid>.txt}
     */
    private void writeToFile(String content, String jmsMessageId) throws IOException {
        String timestamp = LocalDateTime.now().format(FILE_TS);
        String uuid = UUID.randomUUID().toString().replace("-", "");
        String fileName = String.format("message-%s-%s.txt", timestamp, uuid);

        Path filePath = outputDirectory.resolve(fileName);
        Files.writeString(filePath, content, StandardCharsets.UTF_8);

        log.debug("Written: {} (JMSMessageID={})", filePath.getFileName(), jmsMessageId);
    }

    private String safeMessageId(Message message) {
        try {
            return message.getJMSMessageID();
        } catch (Exception e) {
            return "<unknown>";
        }
    }
}
