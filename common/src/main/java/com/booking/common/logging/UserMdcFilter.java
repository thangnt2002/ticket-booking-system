package com.booking.common.logging;

import com.booking.common.entities.UserPrincipal;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

@Component
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class UserMdcFilter extends OncePerRequestFilter {

    public static final String USER_ID = "userId";
    public static final String TEST_ID = "testId";

    private final Tracer tracer;

    public UserMdcFilter(ObjectProvider<Tracer> tracer) {
        this.tracer = tracer.getIfAvailable(() -> Tracer.NOOP);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        // not UserUtils: it throws for other principals (anonymous, internal Feign calls)
        if (!(authentication != null && authentication.getPrincipal() instanceof UserPrincipal user)
                || user.getId() == null) {
            chain.doFilter(request, response);
            return;
        }

        String userId = user.getId().toString();
        String testId = UUID.randomUUID().toString();
        if (tracer != Tracer.NOOP && tracer.currentSpan() != null) {
            try (var u = tracer.createBaggageInScope(USER_ID, userId);
                 var t = tracer.createBaggageInScope(TEST_ID, testId)) {
                chain.doFilter(request, response);
            }
        } else {
            try (MDC.MDCCloseable u = MDC.putCloseable(USER_ID, userId);
                 MDC.MDCCloseable t = MDC.putCloseable(TEST_ID, testId)) {
                chain.doFilter(request, response);
            }
        }
    }
}
