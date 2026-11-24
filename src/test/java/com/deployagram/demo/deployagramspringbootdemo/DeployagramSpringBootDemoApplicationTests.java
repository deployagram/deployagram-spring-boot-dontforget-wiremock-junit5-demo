package com.deployagram.demo.deployagramspringbootdemo;

import com.deployagram.docs.living.logger.jdk.rest.client.DiagramLoggerClient;
import com.deployagram.living.environment.DeployagramEnvironment;
import com.deployagram.wiremock.DeployagramWireMockRecorder;
import com.github.deployagram.annotations.junit5.Deployagram;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ContextConfiguration;

import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
@ContextConfiguration(initializers = DeployagramSpringBootDemoApplicationTests.Initializer.class)
@Deployagram(startEnvironment = true, startProxy = false)
class DeployagramSpringBootDemoApplicationTests {

    private static final String SUGGESTIONS_TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic";
    static final int EMAILER_PORT_NUMBER = 8085;

    private static WireMockServer emailer = new WireMockServer(options().port(EMAILER_PORT_NUMBER));

    static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {
        @Override
        public void initialize(ConfigurableApplicationContext context) {
            emailer.start();
            // The recorder writes each call the application makes to the Emailer double, to the Collector.
            emailer.addMockServiceRequestListener(new DeployagramWireMockRecorder(
                    new DiagramLoggerClient("localhost", collectorPort()), "DontForget", "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer"));
            TestPropertyValues.of(
                    "external.api.base-url=http://localhost:" + EMAILER_PORT_NUMBER,
                    // The Kafka consumer interceptor reports each record to the Collector. The environment may start the
                    // Collector on a port other than the one in application.properties, so point the interceptor at it.
                    "spring.kafka.consumer.properties.logger.port=" + collectorPort()
            ).applyTo(context.getEnvironment());
        }

        private static int collectorPort() {
            return DeployagramEnvironment.getMappedPortForLoggerIfRunning()
                    .orElseThrow(() -> new IllegalStateException("The Deployagram Collector is not running"));
        }
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void messageIsProcessed() {
        givenEmailerAcceptsTheEmail();

        whenMessageArrivesOnKafka();

        thenEmailerIsCalled();
    }

    private void givenEmailerAcceptsTheEmail() {
        WireMock.configureFor("localhost", emailer.port());

        stubFor(post(urlEqualTo("/Emailer/email"))
                .withHeader("Content-Type", equalTo("application/json"))
                .withHeader("Accept", equalTo("application/json"))
                .withRequestBody(equalToJson("""
                        {
                          "email": "test@deployagram.com",
                          "subject": "Don't forget to check this out!",
                          "body": "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"
                        }
                        """))
                .willReturn(
                        aResponse()
                                .withHeader("Content-Type", "application/json")
                                .withStatus(204)
                ));
    }

    private void whenMessageArrivesOnKafka() {
        String message = """
                {
                  "email": "test@deployagram.com",
                  "suggestion": {
                    "name": "Refactoring",
                    "edition": "1st",
                    "format": "paperback",
                    "authors": [
                      "Fowler Martin",
                      "Beck Kent"
                    ]
                  }
                }
                """;

        kafkaTemplate.send(SUGGESTIONS_TOPIC, message);
    }

    private void thenEmailerIsCalled() {
        await().atMost(5, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   verify(postRequestedFor(urlPathEqualTo("/Emailer/email"))
                           .withHeader("Content-Type", equalTo("application/json"))
                           .withHeader("Accept", equalTo("application/json"))
                           .withRequestBody(equalToJson("""
                                   {
                                     "email": "test@deployagram.com",
                                     "subject": "Don't forget to check this out!",
                                     "body": "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"
                                   }
                                   """))
                   );
               });
    }

    @AfterAll
    static void teardown() {
        emailer.stop();
    }
}
