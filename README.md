# Deployagram Spring Boot DontForget demo (JUnit 5, WireMock, Kafka)

A Spring Boot version of DontForget. It reads book suggestions from Kafka and emails the reader through the Emailer. Its
service test stubs the Emailer with WireMock, and [Deployagram](https://deployagram.com) records the calls. There is no
Deployagram HTTP Proxy in this demo.

It is the WireMock counterpart of
[`deployagram-spring-boot-dontforget-junit5-proxy-demo`](../deployagram-spring-boot-dontforget-junit5-proxy-demo),
which routes the same calls through the Proxy.

## What it does

The app listens on `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`. Each message is a suggestion from
BookOverflow:

```json
{
  "email": "test@deployagram.com",
  "suggestion": { "name": "Refactoring", "edition": "1st", "format": "paperback", "authors": ["Fowler Martin", "Beck Kent"] }
}
```

For each message it calls the Emailer:

```
POST /Emailer/email
{ "email": "...", "subject": "Don't forget to check this out!", "body": "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!" }
```

The Emailer's base URL is `external.api.base-url`, which is `http://localhost:9001` by default. The test points it at WireMock.

## What it is for

* test a Kafka consumer that calls an HTTP service, with **WireMock** standing in for the service;
* record each call the application makes, and the answer the double gives, with **Deployagram**, without a Proxy;
* write the tests in **JUnit 5**, with **given / when / then** steps.

The test never calls the Emailer itself. It publishes a suggestion to Kafka, and the application makes the call.

## Tech

* Java 21, Spring Boot 3.5.7, Gradle 8.14 (checked-in wrapper)
* Spring Kafka, Testcontainers with `confluentinc/cp-kafka:7.6.1`
* JUnit 5, WireMock 2.35.1, Awaitility
* Deployagram: `deployagram-annotations-junit5` 1.2.0, `deployagram-wiremock` 1.0.0, `deployagram-kafka-interceptors` 1.1.0

## Project layout

```
src/main/java/com/deployagram/demo/
    DeployagramSpringBootDemoApplication.java   the Spring Boot application
    kafka/SuggestionConsumer.java               @KafkaListener on ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic
    kafka/SuggestionMessage.java                the suggestion, as BookOverflow publishes it
    service/EmailerService.java                 POST /Emailer/email
    model/EmailRequest.java                     the email the Emailer receives
    config/AppConfig.java                       the Emailer client configuration
src/main/resources/application.properties       the Emailer URL and the Kafka consumer settings
src/test/java/com/deployagram/demo/deployagramspringbootdemo/
    DeployagramSpringBootDemoApplicationTests.java   the service test, with the Emailer double
    TestcontainersConfiguration.java                 the Kafka broker, on the deployagram network
    TestBootApplication.java                         the application used by the test
```

## Run the tests

You need Java 21, Docker running, and the Deployagram images pulled.

Java 21 is set by the `.sdkmanrc` file in this folder. Run `sdk env` here, or turn on SDKMAN's auto-env, before you build. Shells that don't load SDKMAN, such as IDE run configurations and CI, need `JAVA_HOME` set to a Java 21 JDK instead.

Create two files in this folder. Both are listed in `.gitignore`. **Never commit them.**

`.env`

```
DEPLOYAGRAM_LICENSE_KEY=<your licence key>
DEPLOYAGRAM_CLOUD_USERNAME=<your Deployagram Cloud username>
DEPLOYAGRAM_CLOUD_PASSWORD=<your Deployagram Cloud password>
DEPLOYAGRAM_CLIENT_ID=<your Deployagram client ID>
```

`.deployagram` contains your licence file (the `-----BEGIN LICENSE FILE-----` block).

From the command line, the `set -a` line exports the variables in `.env` for the Gradle run:

```bash
sdk env
set -a; source .env; set +a
./gradlew test
```

From IntelliJ IDEA, the run configuration does not read `.env`. Add the same variables to the run configuration's
environment variables, or use the EnvFile plugin pointed at `.env`.

The `@Deployagram` annotation starts the Collector if one is not already running, so the test is recorded even when no
Collector was started beforehand. It does not start an HTTP Proxy.

### What the test checks

`messageIsProcessed` has three steps:

* **given** the Emailer accepts an email with the expected subject and body, as a WireMock stub;
* **when** a suggestion for `test@deployagram.com` is published to `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`;
* **then** the Emailer receives exactly that email, within five seconds.

## Deployagram instrumentation

* `@Deployagram(startEnvironment = true, startProxy = false)` starts the Collector, and no Proxy.
* `DeployagramWireMockRecorder` is attached to the WireMock server. It records each request the application sends to the
  Emailer, and the response, under the callers `DontForget` and `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer`.
* `deployagram-kafka-interceptors` reports each consumed record under `DontForget`. The test points the interceptor at the
  Collector that the environment is using, and registers the Kafka broker with the Collector.

```
  test ──► Kafka (ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic) ──► SuggestionConsumer ──► Emailer double (WireMock)
                                   │                     │                       │
                                   ▼                     ▼                       ▼
                    LoggingConsumerInterceptor    POST /Emailer/email    DeployagramWireMockRecorder
                                   │                                             │
                                   └──────────────► Collector (localhost) ◄───────┘
```

## Decisions

- **No Proxy.** The application calls the Emailer directly, and WireMock is the Emailer. The recorder sits inside WireMock,
  so there is no Proxy to route the calls through.
- **The recorder is a WireMock request listener.** WireMock calls it before it sends each answer, so each request is in the
  Collector before the application sees the response. Requests that match no stub are recorded too.
- **The callee is the qualified Emailer name**, `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer`, as the other demos name it.
- **The Kafka broker is on the `deployagram` network.** The Collector reads from it, so it is registered with the Collector
  under an internal listener, as the Micronaut and BookOverflow demos do.

## History

The commits go in this order:

* **Add tests for the DontForget application, with JUnit 5 and WireMock.** The service test, with no Deployagram code.
  It fails until the application exists.
* **Add the DontForget application, to make the service tests pass.** The consumer, the Emailer client and the Spring
  configuration.
* **Instrument the DontForget tests with Deployagram, recording WireMock without a proxy.** The annotation, the recorder,
  the Kafka registration and the pipeline.

## [License](./LICENSE)
