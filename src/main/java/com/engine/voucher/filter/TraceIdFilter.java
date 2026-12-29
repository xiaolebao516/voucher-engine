package com.engine.voucher.filter;

import com.engine.voucher.constant.TraceConstant;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class TraceIdFilter extends OncePerRequestFilter {

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String traceId = request.getHeader(TraceConstant.TRACE_ID_HEADER);
        if (traceId == null || traceId.isBlank()) {
            traceId = fastTraceId();
        }
        MDC.put(TraceConstant.TRACE_ID_KEY, traceId);
        response.setHeader(TraceConstant.TRACE_ID_HEADER, traceId);
        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove(TraceConstant.TRACE_ID_KEY);
        }
    }

    /** 无锁 16 位十六进制 TraceId，消除高并发下 UUID.randomUUID() 全局 SecureRandom 锁竞争与多次字符串分配。 */
    private static String fastTraceId() {
        long v = ThreadLocalRandom.current().nextLong();
        char[] buf = new char[16];
        for (int i = 15; i >= 0; i--) {
            buf[i] = HEX[(int) (v & 0xF)];
            v >>>= 4;
        }
        return new String(buf);
    }
}
