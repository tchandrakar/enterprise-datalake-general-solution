package com.hilabs.lakehouse.control.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.http.codec.json.Jackson2JsonDecoder;
import org.springframework.http.codec.json.Jackson2JsonEncoder;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Two named {@link WebClient}s:
 * <ul>
 *   <li><b>sparkMasterWebClient</b> — Standalone master REST submit API + the
 *       master Web UI ({@code /json/}, {@code /api/v1/applications}).</li>
 *   <li><b>producerSvcWebClient</b> — producer-svc replay + pending-files.</li>
 * </ul>
 *
 * <p>Spark's master Web UI {@code /json/} returns {@code Content-Type: text/json}
 * (non-standard), which the default WebClient Jackson decoder — registered only for
 * {@code application/json} — rejects with {@code UnsupportedMediaTypeException}
 * (the noisy log spam every poll). We register a Jackson decoder that ALSO accepts
 * {@code text/json} (and {@code text/plain}) so {@code /json/} parses cleanly.
 */
@Configuration
@RequiredArgsConstructor
public class WebClientConfig {

    private final SparkProps sparkProps;
    private final ProducerProps producerProps;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Decoder that accepts application/json AND Spark's non-standard text/json. */
    private static ExchangeStrategies jsonStrategies() {
        MediaType[] supported = {
                MediaType.APPLICATION_JSON,
                new MediaType("text", "json"),
                new MediaType("text", "json", StandardCharsets.UTF_8),
                MediaType.TEXT_PLAIN
        };
        return ExchangeStrategies.builder()
                .codecs(c -> {
                    c.defaultCodecs().jackson2JsonDecoder(new Jackson2JsonDecoder(MAPPER, supported));
                    c.defaultCodecs().jackson2JsonEncoder(new Jackson2JsonEncoder(MAPPER, MediaType.APPLICATION_JSON));
                    c.defaultCodecs().maxInMemorySize(8 * 1024 * 1024);
                })
                .build();
    }

    @Bean(name = "sparkMasterWebClient")
    public WebClient sparkMasterWebClient() {
        return WebClient.builder()
                .baseUrl(sparkProps.getMaster().getUrl())
                .clientConnector(timedConnector(sparkProps.getMaster().getTimeoutMs()))
                .exchangeStrategies(jsonStrategies())
                .build();
    }

    @Bean(name = "sparkMasterUiWebClient")
    public WebClient sparkMasterUiWebClient() {
        return WebClient.builder()
                .baseUrl(sparkProps.getMaster().getWebUi())
                .clientConnector(timedConnector(sparkProps.getMaster().getTimeoutMs()))
                .exchangeStrategies(jsonStrategies())
                .build();
    }

    @Bean(name = "producerSvcWebClient")
    public WebClient producerSvcWebClient() {
        return WebClient.builder()
                .baseUrl(producerProps.getBaseUrl())
                .clientConnector(timedConnector(producerProps.getTimeoutMs()))
                .exchangeStrategies(jsonStrategies())
                .build();
    }

    private ReactorClientHttpConnector timedConnector(long timeoutMs) {
        HttpClient http = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) Math.min(timeoutMs, Integer.MAX_VALUE))
                .responseTimeout(Duration.ofMillis(timeoutMs))
                .doOnConnected(conn -> conn
                        .addHandlerLast(new ReadTimeoutHandler(timeoutMs, TimeUnit.MILLISECONDS))
                        .addHandlerLast(new WriteTimeoutHandler(timeoutMs, TimeUnit.MILLISECONDS)));
        return new ReactorClientHttpConnector(http);
    }
}
