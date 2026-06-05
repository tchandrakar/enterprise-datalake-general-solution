package com.hilabs.lakehouse.control.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Properties;

/**
 * Singleton {@link AdminClient} used by {@code KafkaService} for topic
 * metadata, consumer-group offsets and lag math. Created eagerly so that
 * a bad bootstrap server is visible at startup (Kafka admin won't actually
 * connect until first call, but instantiating verifies the props are valid).
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class KafkaAdminClientBean {

    private final KafkaProps props;

    @Bean(destroyMethod = "close")
    public AdminClient kafkaAdminClient() {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers());
        p.put(AdminClientConfig.CLIENT_ID_CONFIG, "control-plane-api-admin");
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) props.getAdmin().getRequestTimeoutMs());
        log.info("Kafka AdminClient created bootstrap={}", props.getBootstrapServers());
        return AdminClient.create(p);
    }
}
