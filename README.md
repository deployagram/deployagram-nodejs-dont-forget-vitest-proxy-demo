# Deployagram Node.js Don't Forget demo (Vitest, HTTP Proxy)

The application reads suggestions from a Kafka topic, `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`,
and sends an email for each one by calling the Emailer over HTTP (`POST /Emailer/email`). Each message is
Avro, with its schema held in Confluent Schema Registry.

This is the proxy version of the demo. The HTTP calls to the Emailer go through the Deployagram HTTP
Proxy, and the service test stubs the Emailer with a plain Node.js HTTP server. The MSW version is
`deployagram-nodejs-dont-forget-vitest-msw-demo`.

## Status

- [x] Service test: `test/suggestion-processing.test.ts`. The test checks that the email reaches the Emailer
  double, with the application's Emailer calls routed through the Proxy. The Proxy's record of the call is in the
  Collector's sequence diagram, and the test does not read it back.
- [x] Application: `src/app.ts` reads the topic with `kafkajs`, decodes each Avro message with the
  Schema Registry, and posts each email to the Emailer.
- [x] Kafka instrumentation: the service test reports each consumed record to the Collector with
  `@deployagram/kafkajs`. The Collector reads the record from the broker and decodes it.
- [x] No Deployagram code in the application: the service test wraps the consumer and routes the
  Emailer calls through the Proxy.

## Running the application

```bash
npm install
npm run build
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 EMAILER_BASE_URL=http://localhost:9001 node dist/main.js
```

## Tests

```bash
npm install
npm test
```

Docker must be running. The `.env` file holds the licence key and cloud credentials, and the `.deployagram` licence file goes in this folder. See [Licence](#licence).

The service test uses `@deployagram/vitest`, which finds or starts the Collector and the Proxy, and posts
the Proxy configuration before the test:

| Proxy setting | Value | Meaning |
|---|---|---|
| `proxy.namesOfSourceApps.Emailer/email` | `DontForget` | The caller, shown on the diagram |
| `proxy.proxiedAppNames.Emailer/email` | `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer` | The Emailer, shown on the diagram |
| `proxy.proxiedApps.Emailer/email` | `http://host.docker.internal:9050/Emailer/email` | Where the Proxy forwards the call: the HTTP double on the host |

The Emailer double listens on port 9050 on all interfaces, so the Proxy's container can reach it through
`host.docker.internal`. Docker Desktop provides that name on macOS and Windows.

The Collector must be in runtime configuration mode, so that the test can point it at its Kafka broker and
Schema Registry. The test sets `KAFKA_BROKER_LOCATION_MODE=RUNTIME` and `SCHEMA_REGISTRY_LOCATION_MODE=RUNTIME`
when it starts a Collector. A Collector that was already running must already be in runtime mode.

## Dependencies on unpublished packages

`@deployagram/vitest` is linked from the local monorepo, as `file:../../../node/packages/vitest`. Version
0.2.0 depends on `@deployagram/environment` 0.2.0, so that the test's `loggerEnvironment` setting reaches
the Collector. Replace the link with `^0.2.0` once the vitest package is published.

## Decisions

- **Kafka image.** `apache/kafka-native` does not work with testcontainers' Kafka module, which starts the
  broker with `/etc/confluent/docker/run`. That script is only in Confluent's images, so the tests use
  `confluentinc/cp-kafka:7.6.1` in KRaft mode.

- **Avro with Confluent Schema Registry.** The message follows `test/resources/avro/dont_forget_message.avsc`,
  the schema the Java Don't Forget demo uses. The value is registered under the subject
  `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic-value`. The application decodes it with
  `@kafkajs/confluent-schema-registry`.

- **The recipient is in the request body.** The Emailer is called as `POST /Emailer/email`, with the email
  address in the JSON body.

- **An HTTP double, not MSW.** The Emailer is a plain Node.js HTTP server, so the Proxy can reach it as it
  would reach a real service.

## Licence

The tests need a Deployagram licence. The licence is not in this repository. Get your own at [deployagram.com](https://deployagram.com), then put these two local files in this folder. Git ignores both:

- `.env` with `DEPLOYAGRAM_LICENSE_KEY=<your key>`, and the cloud credentials if the tests use them
- `.deployagram`, the licence file that comes with your key

Without a licence the Proxy or Collector stops at start-up, and the tests fail.
