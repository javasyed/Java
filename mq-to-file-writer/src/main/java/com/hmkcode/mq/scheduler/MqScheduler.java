package com.hmkcode.mq.scheduler;

import com.hmkcode.mq.service.MqReaderService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * Scheduled trigger that fires the MQ drain every 30 minutes.
 *
 * <p>The cron expression {@code 0 0/30 * * * *} fires at seconds=0,
 * minutes=0 and minutes=30 of every hour, every day – i.e. exactly every
 * 30 minutes on the clock boundary.
 *
 * <p>Override via {@code app.scheduler.cron} in {@code application.properties}
 * or as an environment variable {@code APP_SCHEDULER_CRON} without changing
 * the code.
 *
 * <h3>Why cron instead of fixedDelay/fixedRate?</h3>
 * <ul>
 *   <li>{@code fixedDelay} restarts the 30-minute clock <em>after</em> the
 *       previous run finishes – so the schedule drifts if a run takes a long
 *       time.</li>
 *   <li>{@code fixedRate} fires every 30 minutes from app startup, which
 *       means the exact wall-clock time depends on when the app was deployed.</li>
 *   <li>Cron fires at a predictable wall-clock time (00 and 30 past the hour)
 *       every hour, regardless of run duration or restart time – ideal for
 *       operational predictability.</li>
 * </ul>
 */
@Component
public class MqScheduler {

    private static final Logger log = LoggerFactory.getLogger(MqScheduler.class);

    private final MqReaderService mqReaderService;

    public MqScheduler(MqReaderService mqReaderService) {
        this.mqReaderService = mqReaderService;
    }

    /**
     * Runs at :00 and :30 of every hour.
     *
     * <p>{@code zone} defaults to the JVM default time zone; set
     * {@code spring.task.scheduling.pool.size} > 1 if you add more
     * scheduled tasks to this application.
     */
    @Scheduled(cron = "${app.scheduler.cron:0 0/30 * * * *}")
    public void run() {
        log.info("=== MQ drain job triggered at {} ===", LocalDateTime.now());
        try {
            int count = mqReaderService.drainAndWrite();
            log.info("=== MQ drain job finished. Total files written: {} ===", count);
        } catch (Exception e) {
            log.error("MQ drain job encountered an unexpected error.", e);
        }
    }
}
