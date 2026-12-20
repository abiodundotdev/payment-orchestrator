package io.github.abiodundotdev.payments;

import io.github.abiodundotdev.payments.psp.PspClient;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

@TestConfiguration
public class FakeProviders {
    public enum Mode { SUCCEED, PENDING, DECLINE, DOWN, TIMEOUT }

    public static class Fake implements PspClient {
        private final String name;
        public volatile Mode mode = Mode.SUCCEED;
        public volatile ChargeResult.Outcome statusAnswer = ChargeResult.Outcome.SUCCEEDED;
        public volatile long delayMillis = 0;
        public final AtomicInteger charges = new AtomicInteger();
        public final Set<UUID> charged = ConcurrentHashMap.newKeySet();

        Fake(String name) { this.name = name; }

        @Override public String name() { return name; }

        @Override
        public ChargeResult charge(ChargeRequest r) {
            try { Thread.sleep(delayMillis); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            if (mode == Mode.DOWN) throw new NotDeliveredException(name + " unreachable", null);
            charges.incrementAndGet();
            charged.add(r.paymentId());
            return switch (mode) {
                case SUCCEED -> new ChargeResult(ChargeResult.Outcome.SUCCEEDED, name + "-" + r.paymentId(), null);
                case PENDING -> new ChargeResult(ChargeResult.Outcome.PENDING, name + "-" + r.paymentId(), null);
                case DECLINE -> new ChargeResult(ChargeResult.Outcome.DECLINED, name + "-" + r.paymentId(), "insufficient_funds");
                case TIMEOUT -> throw new OutcomeUnknownException(name + " did not answer", null);
                case DOWN -> throw new IllegalStateException();
            };
        }

        @Override
        public ChargeResult status(UUID paymentId) { return new ChargeResult(statusAnswer, name + "-" + paymentId, null); }

        public void reset() { mode = Mode.SUCCEED; statusAnswer = ChargeResult.Outcome.SUCCEEDED; delayMillis = 0; charges.set(0); charged.clear(); }
    }

    @Bean Fake providerA() { return new Fake("provider-a"); }
    @Bean Fake providerB() { return new Fake("provider-b"); }
}
