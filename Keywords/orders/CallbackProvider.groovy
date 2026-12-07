package orders

import com.kms.katalon.core.annotation.Keyword
import com.sun.net.httpserver.HttpServer
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.TimeUnit

class CallbackProvider implements Closeable {
    private HttpServer server
    private final def received = new ArrayBlockingQueue<Map>(1)

    @Keyword
    String start() {
        assert server == null : 'Provider already running'
        server = HttpServer.create(new InetSocketAddress('127.0.0.1', 0), 0)
        server.createContext('/callback') { exchange ->
            try {
                int status = 202
                Map body = [accepted: true]
                if (exchange.requestMethod != 'POST' || exchange.requestURI.path != '/callback') {
                    status = 405; body = [error: 'POST /callback required']
                } else {
                    byte[] raw = exchange.requestBody.readNBytes(65537)
                    if (raw.length > 65536) {
                        status = 413; body = [error: 'Payload too large']
                    } else {
                        try {
                            def payload = new JsonSlurper().parseText(new String(raw, 'UTF-8'))
                            if (!(payload instanceof Map)) throw new IllegalArgumentException('Expected object')
                            if (!received.offer(payload)) { status = 409; body = [error: 'Callback already received'] }
                        } catch (Exception ignored) {
                            status = 400; body = [error: 'Invalid JSON object']
                        }
                    }
                }
                byte[] response = JsonOutput.toJson(body).getBytes('UTF-8')
                exchange.responseHeaders.set('Content-Type', 'application/json')
                exchange.sendResponseHeaders(status, response.length)
                exchange.responseBody.write(response)
            } finally {
                exchange.close()
            }
        }
        server.start()
        "http://127.0.0.1:${server.address.port}/callback"
    }

    @Keyword
    Map awaitCallback() {
        Map payload = received.poll(5, TimeUnit.SECONDS)
        assert payload != null : 'Callback not received within 5 seconds'
        payload
    }

    @Keyword
    void close() {
        server?.stop(0)
        server = null
    }
}
