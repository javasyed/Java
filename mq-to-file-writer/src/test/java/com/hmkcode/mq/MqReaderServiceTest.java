package com.hmkcode.mq;

import com.hmkcode.mq.service.MqReaderService;
import jakarta.jms.TextMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class MqReaderServiceTest {

    @Mock
    JmsTemplate jmsTemplate;

    @Mock
    TextMessage textMessage;

    @TempDir
    Path tempDir;

    MqReaderService service;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        service = new MqReaderService(jmsTemplate, tempDir);
        ReflectionTestUtils.setField(service, "queueName", "TEST.QUEUE");
    }

    @Test
    void drainAndWrite_writesOneFilePerMessage() throws Exception {
        // Simulate two messages then empty queue
        when(jmsTemplate.receive("TEST.QUEUE"))
                .thenReturn(textMessage)
                .thenReturn(textMessage)
                .thenReturn(null);

        when(textMessage.getText()).thenReturn("Hello World");
        when(textMessage.getJMSMessageID()).thenReturn("ID:test-1");

        int count = service.drainAndWrite();

        assertThat(count).isEqualTo(2);

        List<Path> files = Files.list(tempDir).toList();
        assertThat(files).hasSize(2);
        for (Path f : files) {
            assertThat(f.getFileName().toString()).startsWith("message-");
            assertThat(Files.readString(f)).isEqualTo("Hello World");
        }
    }

    @Test
    void drainAndWrite_emptyQueue_writesNoFiles() {
        when(jmsTemplate.receive("TEST.QUEUE")).thenReturn(null);

        int count = service.drainAndWrite();

        assertThat(count).isEqualTo(0);
        assertThat(tempDir.toFile().list()).isEmpty();
    }
}
