package com.example.magrathea.s3api.cucumber.listenershutdown;

import com.example.magrathea.s3api.awscli.AwsCliTestApp;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.reactive.context.ReactiveWebServerApplicationContext;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Isolated process: a blocked framework close must not block the acceptance runner. */
public final class ReactiveListenerShutdownProbe {
    private ReactiveListenerShutdownProbe() {
    }

    public static void main(String[] args) throws Exception {
        if (Runtime.version().feature() != 21) {
            throw new IllegalStateException("The listener shutdown probe requires Java 21");
        }
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        for (int iteration = 1; iteration <= 8; iteration++) {
            var context = new SpringApplicationBuilder(AwsCliTestApp.class)
                .properties("server.port=0", "server.shutdown=graceful", "s3.security.enabled=false",
                    "spring.main.web-application-type=reactive", "spring.main.banner-mode=off",
                    "logging.level.root=ERROR")
                .run();
            try {
                int port = ((ReactiveWebServerApplicationContext) context).getWebServer().getPort();
                var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/"))
                    .timeout(Duration.ofSeconds(5)).GET().build();
                var response = client.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() != 200 || !response.body().contains("ListAllMyBucketsResult")) {
                    throw new IllegalStateException("ListBuckets failed in iteration " + iteration
                        + ": status=" + response.statusCode());
                }
            } finally {
                context.close();
            }
            System.out.println("LIST_AND_CLOSE_OK " + iteration);
        }
    }
}
