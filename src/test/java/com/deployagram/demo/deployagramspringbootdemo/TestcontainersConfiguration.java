package com.deployagram.demo.deployagramspringbootdemo;

import com.deployagram.living.environment.DeployagramEnvironment;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

@TestConfiguration(proxyBeanMethods = false)
class TestcontainersConfiguration {

    private static final String DEPLOYAGRAM_NETWORK = "deployagram";
    private static final int KAFKA_COLLECTOR_PORT = 19092;

    /**
     * The broker runs on the shared "deployagram" Docker network, so the Deployagram Collector can read from it. It is
     * registered with the Collector, as the other Java demos do, so the Collector can read the records it reports.
     */
    @Bean
    @ServiceConnection
    ConfluentKafkaContainer kafkaContainer() {
        String containerName = "dontforget-kafka-" + UUID.randomUUID().toString().substring(0, 8);
        ConfluentKafkaContainer kafka = new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
                .withNetworkMode(DEPLOYAGRAM_NETWORK)
                .withCreateContainerCmdModifier(command -> command.withName(containerName))
                .withListener(containerName + ":" + KAFKA_COLLECTOR_PORT);
        kafka.start();
        registerKafkaWithCollector("PLAINTEXT://" + containerName + ":" + KAFKA_COLLECTOR_PORT);
        return kafka;
    }

    private static void registerKafkaWithCollector(String bootstrapServersForCollector) {
        String collectorUrl = "http://localhost:" + DeployagramEnvironment.getMappedPortForLoggerIfRunning()
                .orElseThrow(() -> new IllegalStateException("The Deployagram Collector is not running"));
        try {
            HttpURLConnection connection = (HttpURLConnection) new URL(collectorUrl + "/kafka/configuration").openConnection();
            connection.setRequestMethod("PUT");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setDoOutput(true);
            try (OutputStream out = connection.getOutputStream()) {
                out.write(("{\"bootstrapServers\":\"" + bootstrapServersForCollector + "\"}").getBytes(StandardCharsets.UTF_8));
            }
            int status = connection.getResponseCode();
            connection.disconnect();
            // 409 means a shared Collector was configured by an earlier run, which is fine.
            if (status != 204 && status != 409) {
                throw new IllegalStateException("The Deployagram Collector refused its Kafka configuration with HTTP " + status);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Could not register Kafka with the Deployagram Collector", e);
        }
    }

}
