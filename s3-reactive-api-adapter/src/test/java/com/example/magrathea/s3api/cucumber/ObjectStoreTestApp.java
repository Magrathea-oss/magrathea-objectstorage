package com.example.magrathea.s3api.cucumber;

import com.example.magrathea.s3api.config.JacksonXmlCodecConfig;
import com.example.magrathea.s3api.cucumber.steps.CommonSteps;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.core.env.Environment;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.HandlerStrategies;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;
import tools.jackson.dataformat.xml.XmlMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

@SpringBootApplication
@ComponentScan({
    "com.example.magrathea.objectstore",
    "com.example.magrathea.reactive"
})
public class ObjectStoreTestApp {

    public static void main(String[] args) {
        SpringApplication.run(ObjectStoreTestApp.class, args);
    }

    @Bean
    public ApplicationRunner testProcessPortFileWriter(
            @Value("${magrathea.test.port-file:}") String portFile, Environment environment) {
        return (ApplicationArguments arguments) -> {
            if (portFile.isBlank()) {
                return;
            }
            Path readyFile = Path.of(portFile);
            try {
                Files.createDirectories(readyFile.getParent());
                int port = environment.getRequiredProperty("local.server.port", Integer.class);
                Files.writeString(readyFile, Integer.toString(port), StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new UncheckedIOException("Unable to publish the child process HTTP port", e);
            }
        };
    }

    @Bean
    public CommonSteps commonSteps() {
        return new CommonSteps();
    }

    @Bean
    public WebTestClient webTestClient(@Qualifier("s3Routes") RouterFunction<ServerResponse> s3Routes) {
        var builder = XmlMapper.builder();
        var strategies = HandlerStrategies.builder()
            .codecs(config -> {
                config.customCodecs().register(new JacksonXmlCodecConfig.JacksonXmlEncoder(builder));
                config.customCodecs().register(new JacksonXmlCodecConfig.JacksonXmlDecoder(builder));
            })
            .build();
        return WebTestClient.bindToRouterFunction(s3Routes)
            .handlerStrategies(strategies)
            .build();
    }
}
