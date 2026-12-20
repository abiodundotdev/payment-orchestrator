package io.github.abiodundotdev.payments.service;

import io.github.abiodundotdev.payments.domain.Repositories;
import io.github.abiodundotdev.payments.psp.PaymentRouter;
import java.time.Clock;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Limit;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Payments stuck in PROCESSING (a lost webhook, or a charge that timed out) are looked up at their provider by
 * payment id and settled. Safe to run on every replica: updates go through the row lock and the state machine.
 */
@Component
public class Reconciler {
    private static final Logger log = LoggerFactory.getLogger(Reconciler.class);
    private final Repositories.Payments payments;
    private final PaymentRouter router;
    private final PaymentService service;
    private final Clock clock;
    private final Duration after;

    public Reconciler(Repositories.Payments payments, PaymentRouter router, PaymentService service, Clock clock,
                      @Value("${payments.reconcile-after:PT2M}") Duration after) {
        this.payments = payments;
        this.router = router;
        this.service = service;
        this.clock = clock;
        this.after = after;
    }

    @Scheduled(fixedDelayString = "${payments.reconcile-every-ms:60000}")
    public int reconcile() {
        int settled = 0;
        for (var id : payments.findStuck(clock.instant().minus(after), Limit.of(200))) {
            var p = payments.findById(id).orElseThrow();
            try {
                var result = router.client(p.getProvider()).status(id);
                if (service.applyLocked(id, result)) settled++;
            } catch (RuntimeException e) {
                log.warn("Could not reconcile payment {} with {}: {}", id, p.getProvider(), e.toString());
            }
        }
        return settled;
    }
}
