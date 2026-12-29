import com.engine.voucher.VoucherEngineApplication;
import com.sun.net.httpserver.HttpServer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Isolated benchmark launcher for Metric C (Pure MQ Backlog Drain TPS).
 * Boots unmodified VoucherEngineApplication and exposes a loopback-only control port (18082)
 * to pause/resume RabbitListenerEndpointRegistry on an already JIT-warmed JVM.
 */
public final class DrainBenchLauncher {
    public static void main(String[] args) throws Exception {
        ConfigurableApplicationContext ctx = SpringApplication.run(VoucherEngineApplication.class, args);
        RabbitListenerEndpointRegistry registry = ctx.getBean(RabbitListenerEndpointRegistry.class);

        HttpServer ctrl = HttpServer.create(new InetSocketAddress("127.0.0.1", 18082), 16);
        ctrl.createContext("/stop", ex -> {
            registry.stop();
            reply(ex, 200, "STOPPED\n");
        });
        ctrl.createContext("/start", ex -> {
            registry.start();
            reply(ex, 200, "STARTED\n");
        });
        ctrl.createContext("/status", ex -> {
            boolean running = registry.isRunning();
            reply(ex, 200, (running ? "RUNNING" : "STOPPED") + "\n");
        });
        ctrl.start();
        System.out.println("DRAIN_CTRL_READY port=18082");
        System.out.flush();
    }

    private static void reply(com.sun.net.httpserver.HttpExchange ex, int code, String body) throws java.io.IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(code, b.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(b);
        }
    }
}
