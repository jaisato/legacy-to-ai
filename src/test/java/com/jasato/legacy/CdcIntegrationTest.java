package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jasato.legacy.security.TokenService;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/** Real HTTP -> PostgreSQL WAL -> Debezium -> Kafka, isolated from the local stack. */
@EnabledIfSystemProperty(named = "cdc.tests", matches = "true")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CdcIntegrationTest {
  static final String PG_IMAGE =
      "postgres:17-alpine@sha256:d3244e8ce3f165ee3c93d9c4a4b1d0fe48b3a89e2287b717fdcbbde92d405065";
  static final String KAFKA_IMAGE =
      "apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40";
  static final String CONNECT_IMAGE =
      "quay.io/debezium/connect:3.3.1.Final@sha256:18ad5f606365b69133fec658d63b37483a54af171b4c9561e00e87c0303ea443";
  static final Network NETWORK = Network.newNetwork();
  static final String APP_PASSWORD = UUID.randomUUID().toString();
  static final String MIGRATION_PASSWORD = UUID.randomUUID().toString();
  static final String CDC_PASSWORD = UUID.randomUUID().toString();
  static final String TICKET_TOKEN = UUID.randomUUID().toString() + UUID.randomUUID();
  static final PostgreSQLContainer DB =
      new PostgreSQLContainer(DockerImageName.parse(PG_IMAGE).asCompatibleSubstituteFor("postgres"))
          .withNetwork(NETWORK)
          .withNetworkAliases("db")
          .withCommand("postgres", "-c", "wal_level=logical");

  // Extra listener is the documented Testcontainers bridge between host client and Connect.
  // https://java.testcontainers.org/modules/kafka/#register-listeners
  // Docker reallocates anonymous published ports on restart. Reserve an ephemeral
  // loopback port explicitly so the advertised Kafka listener remains valid.
  static int availablePort() {
    try (var socket = new java.net.ServerSocket(0, 0, java.net.InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    } catch (java.io.IOException error) {
      throw new IllegalStateException(error);
    }
  }

  static final int KAFKA_PORT = availablePort();
  static final KafkaContainer KAFKA =
      new KafkaContainer(
              DockerImageName.parse(KAFKA_IMAGE).asCompatibleSubstituteFor("apache/kafka"))
          .withNetwork(NETWORK)
          .withNetworkAliases("kafka")
          .withListener("kafka:19092")
          .withCreateContainerCmdModifier(
              cmd ->
                  cmd.getHostConfig()
                      .withPortBindings(
                          new com.github.dockerjava.api.model.PortBinding(
                              com.github.dockerjava.api.model.Ports.Binding.bindIpAndPort(
                                  "127.0.0.1", KAFKA_PORT),
                              new com.github.dockerjava.api.model.ExposedPort(9092))));
  static GenericContainer<?> connect;

  static {
    DB.start();
    try (var c = DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
        var s = c.createStatement()) {
      s.execute("CREATE ROLE legacy_app LOGIN PASSWORD '" + APP_PASSWORD + "'");
      s.execute("CREATE ROLE legacy_migrator LOGIN PASSWORD '" + MIGRATION_PASSWORD + "'");
      s.execute("CREATE ROLE legacy_cdc LOGIN REPLICATION PASSWORD '" + CDC_PASSWORD + "'");
      s.execute("GRANT CREATE ON DATABASE " + DB.getDatabaseName() + " TO legacy_migrator");
      s.execute("GRANT CREATE ON SCHEMA public TO legacy_migrator");
    } catch (Exception error) {
      throw new ExceptionInInitializerError(error);
    }
  }

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry r) {
    r.add("spring.datasource.url", DB::getJdbcUrl);
    r.add("spring.datasource.username", () -> "legacy_app");
    r.add("spring.datasource.password", () -> APP_PASSWORD);
    r.add("spring.flyway.enabled", () -> "true");
    r.add("spring.flyway.url", DB::getJdbcUrl);
    r.add("spring.flyway.user", () -> "legacy_migrator");
    r.add("spring.flyway.password", () -> MIGRATION_PASSWORD);
    r.add("support-tickets.service-token", () -> TICKET_TOKEN);
  }

  @Autowired JdbcTemplate jdbc;
  @Autowired ObjectMapper json;
  @Autowired TokenService tokens;
  @Autowired PasswordEncoder passwords;
  @LocalServerPort int port;
  final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  String token;
  UUID tenant;
  final Map<String, JsonNode> received = new LinkedHashMap<>();
  final Map<String, Integer> partitions = new HashMap<>();
  final Map<String, Long> versions = new HashMap<>();
  final String group = "cdc-contract-" + UUID.randomUUID();

  @org.junit.jupiter.api.AfterEach
  void preserveContainerEvidence() throws Exception {
    Path directory = Path.of(".local", "cdc-test-evidence", group);
    Files.createDirectories(directory);
    if (connect != null && connect.isRunning()) {
      try {
        var response =
            http.send(
                HttpRequest.newBuilder(connectUri("/connectors/legacy-outbox/status"))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        Files.writeString(directory.resolve("connector-status.json"), response.body());
      } catch (Exception unavailable) {
        Files.writeString(
            directory.resolve("status-unavailable.txt"), unavailable.getClass().getSimpleName());
      }
    }
    Map<String, GenericContainer<?>> containers = new LinkedHashMap<>();
    if (connect != null && connect.isRunning()) containers.put("connect", connect);
    if (KAFKA.isRunning()) containers.put("kafka", KAFKA);
    if (DB.isRunning()) containers.put("postgres", DB);
    for (var entry : containers.entrySet()) {
      String logs = entry.getValue().getLogs();
      for (String secret :
          List.of(APP_PASSWORD, MIGRATION_PASSWORD, CDC_PASSWORD, DB.getPassword())) {
        logs = logs.replace(secret, "[REDACTED]");
      }
      Files.writeString(directory.resolve(entry.getKey() + ".log"), logs);
    }
  }

  @AfterAll
  static void cleanup() {
    if (connect != null) connect.stop();
    KAFKA.stop();
    DB.stop();
    NETWORK.close();
  }

  @Test
  @Timeout(300)
  void realHttpEventsSurviveConnectorConsumerAndBrokerRestarts() throws Exception {
    tenant = UUID.randomUUID();
    UUID user = UUID.randomUUID();
    jdbc.update("INSERT INTO commerce.tenants(id,name) VALUES (?,?)", tenant, "CDC fixture");
    jdbc.update(
        "INSERT INTO commerce.users(id,tenant_id,username,password_hash,role) VALUES (?,?,?,?,?)",
        user,
        tenant,
        user.toString(),
        passwords.encode("Synthetic-only-password-1!"),
        "ADMIN");
    token = tokens.issue(user, Duration.ofHours(1));
    try (var c = DriverManager.getConnection(DB.getJdbcUrl(), DB.getUsername(), DB.getPassword());
        var s = c.createStatement()) {
      s.execute("GRANT USAGE ON SCHEMA commerce TO legacy_cdc");
      s.execute("GRANT SELECT ON commerce.outbox TO legacy_cdc");
      s.execute(
          "CREATE PUBLICATION legacy_outbox_publication FOR TABLE commerce.outbox WITH (publish='insert')");
    }
    // Existing committed HTTP events exercise the ordered initial snapshot.
    JsonNode customer =
        call(
            "POST",
            "/api/v1/customers",
            Map.of("name", "Private CDC fixture", "email", "private-cdc@example.test"));
    JsonNode product =
        call(
            "POST",
            "/api/v1/products",
            Map.of(
                "sku",
                "cdc-sku",
                "name",
                "CDC original",
                "description",
                "Synthetic",
                "price",
                "12.50",
                "stock",
                10));
    String productId = product.get("id").asText();
    call(
        "PUT",
        "/api/v1/products/" + productId,
        Map.of(
            "version",
            1,
            "sku",
            "cdc-sku",
            "name",
            "CDC changed",
            "description",
            "Synthetic changed",
            "price",
            "13.00",
            "stock",
            10));
    KAFKA.start();
    try (var admin =
        org.apache.kafka.clients.admin.Admin.create(
            Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
      admin
          .createTopics(
              List.of("customer", "product", "order", "support_ticket").stream()
                  .map(
                      type ->
                          new org.apache.kafka.clients.admin.NewTopic(
                              "legacy.events." + type, 3, (short) 1))
                  .toList())
          .all()
          .get(30, java.util.concurrent.TimeUnit.SECONDS);
    }
    connect =
        new GenericContainer<>(DockerImageName.parse(CONNECT_IMAGE))
            .withNetwork(NETWORK)
            .withExposedPorts(8083)
            .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
            .withEnv("GROUP_ID", "legacy-connect-test")
            .withEnv("CONFIG_STORAGE_TOPIC", "legacy.connect.config")
            .withEnv("OFFSET_STORAGE_TOPIC", "legacy.connect.offsets")
            .withEnv("STATUS_STORAGE_TOPIC", "legacy.connect.status")
            .withEnv("CONFIG_STORAGE_REPLICATION_FACTOR", "1")
            .withEnv("OFFSET_STORAGE_REPLICATION_FACTOR", "1")
            .withEnv("STATUS_STORAGE_REPLICATION_FACTOR", "1")
            .withEnv("OFFSET_FLUSH_INTERVAL_MS", "1000")
            .withEnv("SHUTDOWN_TIMEOUT", "60000")
            .waitingFor(Wait.forHttp("/connectors").forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(2));
    connect.start();
    // This image derives the Connect setting from SHUTDOWN_TIMEOUT, overriding CONNECT_*.
    assertThat(
            connect
                .execInContainer(
                    "sh",
                    "-c",
                    "grep '^task.shutdown.graceful.timeout.ms=' /kafka/config/connect-distributed.properties")
                .getStdout())
        .contains("task.shutdown.graceful.timeout.ms=60000");
    ObjectNode config =
        (ObjectNode) json.readTree(Files.readString(Path.of("docker/cdc/connector.json")));
    config.put("database.hostname", "db");
    config.put("database.port", "5432");
    config.put("database.dbname", DB.getDatabaseName());
    config.put("database.user", "legacy_cdc");
    config.put("database.password", CDC_PASSWORD);
    var registered =
        http.send(
            HttpRequest.newBuilder(connectUri("/connectors/legacy-outbox/config"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(config)))
                .build(),
            HttpResponse.BodyHandlers.discarding());
    assertThat(registered.statusCode()).isIn(200, 201);
    awaitRunning();
    JsonNode order =
        call(
            "POST",
            "/api/v1/orders",
            Map.of(
                "customerId",
                customer.get("id").asText(),
                "lines",
                List.of(Map.of("productId", productId, "quantity", 1))));
    var ticket =
        http.send(
            HttpRequest.newBuilder(
                    URI.create("http://localhost:" + port + "/internal/v1/support-tickets"))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + TICKET_TOKEN)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .header("Content-Type", "application/json")
                .POST(
                    HttpRequest.BodyPublishers.ofString(
                        json.writeValueAsString(
                            Map.of(
                                "tenant_id", tenant,
                                "external_ref", "ab".repeat(32),
                                "category", "infrastructure",
                                "priority", "P2",
                                "title", "CDC ticket",
                                "description", "Synthetic",
                                "affected_lines", List.of("R1"),
                                "approved_by", "synthetic-approver",
                                "approval_ref", "cd".repeat(32)))))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    assertThat(ticket.statusCode()).as(ticket.body()).isEqualTo(201);
    try (var consumer = consumer()) {
      collect(consumer, expected());
      consumer.commitSync();
    }

    connect.getDockerClient().stopContainerCmd(connect.getContainerId()).withTimeout(10).exec();
    call(
        "PUT",
        "/api/v1/orders/" + order.get("id").asText() + "/status",
        Map.of("version", 1, "status", "CONFIRMED"));
    connect.getDockerClient().startContainerCmd(connect.getContainerId()).exec();
    awaitRunning();
    try (var consumer = consumer()) {
      collect(consumer, expected());
      consumer.commitSync();
    }

    KAFKA.getDockerClient().stopContainerCmd(KAFKA.getContainerId()).withTimeout(10).exec();
    call("DELETE", "/api/v1/products/" + productId + "?version=3", null);
    KAFKA.getDockerClient().startContainerCmd(KAFKA.getContainerId()).exec();
    try (var consumer = consumer()) {
      collect(consumer, expected());
      consumer.commitSync();
    }
    assertThat(received.values())
        .anySatisfy(e -> assertThat(e.get("event_type").asText()).isEqualTo("product.deleted"));
    assertThat(received.values())
        .anySatisfy(e -> assertThat(e.get("aggregate_type").asText()).isEqualTo("order"));
    assertThat(received.values())
        .anySatisfy(
            e -> assertThat(e.get("event_type").asText()).isEqualTo("support_ticket.opened"));
    assertThat(received.keySet()).containsExactlyInAnyOrderElementsOf(expected().keySet());
    assertThat(partitions).isNotEmpty();
    assertThat(connect.getLogs()).doesNotContain("Graceful stop of task legacy-outbox-0 failed");
  }

  URI connectUri(String path) {
    var info = connect.getDockerClient().inspectContainerCmd(connect.getContainerId()).exec();
    String mappedPort =
        info.getNetworkSettings()
            .getPorts()
            .getBindings()
            .get(new com.github.dockerjava.api.model.ExposedPort(8083))[0]
            .getHostPortSpec();
    return URI.create("http://" + connect.getHost() + ":" + mappedPort + path);
  }

  void awaitRunning() throws Exception {
    long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    while (System.nanoTime() < end) {
      try {
        var r =
            http.send(
                HttpRequest.newBuilder(connectUri("/connectors/legacy-outbox/status"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() == 200) {
          var state = json.readTree(r.body());
          if (state.path("connector").path("state").asText().equals("RUNNING")
              && state.path("tasks").size() == 1
              && state.path("tasks").get(0).path("state").asText().equals("RUNNING")) return;
        }
      } catch (java.io.IOException ignored) {
        /* bounded startup retry */
      }
      Thread.sleep(250);
    }
    throw new AssertionError("CDC connector did not reach RUNNING within 90 seconds");
  }

  JsonNode call(String method, String path, Object body) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .timeout(Duration.ofSeconds(10))
            .header("Authorization", "Bearer " + token)
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
            .build();
    var response = http.send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as("HTTP mutation %s %s", method, path).isEqualTo(200);
    return json.readTree(response.body());
  }

  Map<String, JsonNode> expected() throws Exception {
    Map<String, JsonNode> result = new LinkedHashMap<>();
    for (String payload :
        jdbc.queryForList(
            "SELECT payload::text FROM commerce.outbox WHERE payload->>'tenant_id'=?",
            String.class,
            tenant.toString())) {
      JsonNode event = json.readTree(payload);
      result.put(event.get("event_id").asText(), event);
    }
    return result;
  }

  KafkaConsumer<String, String> consumer() {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    var consumer = new KafkaConsumer<String, String>(p);
    consumer.subscribe(
        List.of(
            "legacy.events.customer",
            "legacy.events.product",
            "legacy.events.order",
            "legacy.events.support_ticket"));
    return consumer;
  }

  void collect(KafkaConsumer<String, String> consumer, Map<String, JsonNode> expected)
      throws Exception {
    var schema =
        JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(
                Files.readString(Path.of("contracts/event-v2.schema.json")),
                com.networknt.schema.SchemaValidatorsConfig.builder()
                    .formatAssertionsEnabled(true)
                    .build());
    long end = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    while (!received.keySet().containsAll(expected.keySet()) && System.nanoTime() < end) {
      for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
        JsonNode event = json.readTree(record.value());
        assertThat(schema.validate(event)).isEmpty();
        assertThat(record.value())
            .doesNotContain("private-cdc@example.test", "Private CDC fixture");
        String id = event.get("event_id").asText();
        String key =
            event.get("tenant_id").asText()
                + ":"
                + event.get("aggregate_type").asText()
                + ":"
                + event.get("aggregate_id").asText();
        assertThat(record.key()).isEqualTo(key);
        assertThat(event).isEqualTo(expected.get(id));
        assertThat(record.topic())
            .isEqualTo("legacy.events." + event.get("aggregate_type").asText());
        assertThat(record.headers().lastHeader("id")).isNotNull();
        assertThat(new String(record.headers().lastHeader("id").value(), StandardCharsets.UTF_8))
            .isEqualTo(id);
        assertThat(record.headers().lastHeader("event_type")).isNotNull();
        assertThat(
                new String(
                    record.headers().lastHeader("event_type").value(), StandardCharsets.UTF_8))
            .isEqualTo(event.get("event_type").asText());
        Integer previousPartition = partitions.putIfAbsent(key, record.partition());
        if (previousPartition != null) assertThat(record.partition()).isEqualTo(previousPartition);
        if (received.putIfAbsent(id, event) == null) {
          Long previous = versions.put(key, event.get("aggregate_version").asLong());
          if (previous != null)
            assertThat(event.get("aggregate_version").asLong()).isGreaterThan(previous);
        }
      }
    }
    assertThat(received.keySet()).containsAll(expected.keySet());
  }
}
