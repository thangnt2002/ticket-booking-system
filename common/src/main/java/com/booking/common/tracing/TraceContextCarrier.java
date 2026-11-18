package com.booking.common.tracing;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

@Component
public class TraceContextCarrier {

    static final String TRACEPARENT = "traceparent";
    static final String BAGGAGE = "baggage";

    public record TraceHeaders(String traceparent, String baggage) {
        static final TraceHeaders NONE = new TraceHeaders(null, null);
    }

    private final Tracer tracer;
    private final Propagator propagator;

    @Autowired
    public TraceContextCarrier(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        this(tracer.getIfAvailable(() -> Tracer.NOOP), propagator.getIfAvailable(() -> Propagator.NOOP));
    }

    TraceContextCarrier(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    public TraceHeaders capture() {
        Span current = tracer.currentSpan();
        if (current == null) {
            return TraceHeaders.NONE;
        }
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(current.context(), carrier, Map::put);
        return new TraceHeaders(carrier.get(TRACEPARENT), carrier.get(BAGGAGE));
    }

    public <T> T runInTrace(String traceparent, String baggage, String spanName, Supplier<T> action) {
        if (traceparent == null || traceparent.isBlank()) {
            return action.get();
        }
        Map<String, String> carrier = new HashMap<>();
        carrier.put(TRACEPARENT, traceparent);
        if (baggage != null && !baggage.isBlank()) {
            carrier.put(BAGGAGE, baggage);
        }
        Span span = propagator.extract(carrier, Map::get)
                .name(spanName)
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            return action.get();
        } finally {
            span.end();
        }
    }
}
