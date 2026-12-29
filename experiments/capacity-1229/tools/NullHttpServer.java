import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

/**
 * Ultra-fast HTTP/1.1 keep-alive Null Server for calibrating OpenLoopLoadGen
 * and proving zero load-generator bottleneck before any real SUT benchmark.
 */
public final class NullHttpServer {
    private static final byte[] RESP_GET;
    private static final byte[] RESP_POST;

    static {
        byte[] getBody = "{\"id\":1,\"stock\":1000000}".getBytes(StandardCharsets.UTF_8);
        RESP_GET = ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: keep-alive\r\nContent-Length: "
                + getBody.length + "\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);
        byte[] postBody = "抢券成功，订单号：900000000000000001".getBytes(StandardCharsets.UTF_8);
        byte[] postHdr = ("HTTP/1.1 200 OK\r\nContent-Type: text/plain;charset=UTF-8\r\nConnection: keep-alive\r\nContent-Length: "
                + postBody.length + "\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);
        RESP_POST = new byte[postHdr.length + postBody.length];
        System.arraycopy(postHdr, 0, RESP_POST, 0, postHdr.length);
        System.arraycopy(postBody, 0, RESP_POST, postHdr.length, postBody.length);
    }

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 18099;
        ServerSocket server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress("127.0.0.1", port), 4096);
        System.out.println("NULL_SERVER_READY port=" + port);
        System.out.flush();

        byte[] getFull;
        {
            byte[] getBody = "{\"id\":1,\"stock\":1000000}".getBytes(StandardCharsets.UTF_8);
            getFull = new byte[RESP_GET.length + getBody.length];
            System.arraycopy(RESP_GET, 0, getFull, 0, RESP_GET.length);
            System.arraycopy(getBody, 0, getFull, RESP_GET.length, getBody.length);
        }

        while (true) {
            Socket sock = server.accept();
            sock.setTcpNoDelay(true);
            Thread t = new Thread(() -> handle(sock, getFull));
            t.setDaemon(true);
            t.start();
        }
    }

    private static void handle(Socket sock, byte[] getFull) {
        try (Socket s = sock) {
            InputStream in = s.getInputStream();
            OutputStream out = s.getOutputStream();
            byte[] buf = new byte[8192];
            int buffered = 0;
            while (true) {
                int headerEnd = findHeaderEnd(buf, buffered);
                while (headerEnd < 0) {
                    if (buffered == buf.length) {
                        buffered = 0;
                    }
                    int n = in.read(buf, buffered, buf.length - buffered);
                    if (n < 0) {
                        return;
                    }
                    buffered += n;
                    headerEnd = findHeaderEnd(buf, buffered);
                }
                boolean isGet = buf[0] == 'G' && buf[1] == 'E' && buf[2] == 'T';
                out.write(isGet ? getFull : RESP_POST);
                out.flush();
                int rem = buffered - headerEnd;
                if (rem > 0) {
                    System.arraycopy(buf, headerEnd, buf, 0, rem);
                }
                buffered = rem;
            }
        } catch (IOException ignored) {
            // client closed
        }
    }

    private static int findHeaderEnd(byte[] b, int len) {
        for (int i = 0; i <= len - 4; i++) {
            if (b[i] == '\r' && b[i + 1] == '\n' && b[i + 2] == '\r' && b[i + 3] == '\n') {
                return i + 4;
            }
        }
        return -1;
    }
}
