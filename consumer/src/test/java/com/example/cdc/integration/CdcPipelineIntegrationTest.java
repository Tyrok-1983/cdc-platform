package com.example.cdc.integration;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционный тест полного пути: Debezium Connect (реальный контейнер) читает
 * изменения из PostgreSQL и пишет в Kafka, Spring-консюмер записывает событие в ClickHouse.
 * Тег integration: в docker-сборке образа НЕ запускается (нужен Docker-сокет),
 * запускается локально: mvn test
 */
@SpringBootTest
@Testcontainers
@Tag("integration")
class CdcPipelineIntegrationTest {

    static final Network NETWORK = Network.newNetwork();

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.8.0"))
            .withNetwork(NETWORK);

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.3"))
            .withNetwork(NETWORK)
            .withNetworkAliases("postgres")
            .withDatabaseName("shop")
            .withInitScript("sql/postgres-init.sql")
            .withCommand("postgres", "-c", "wal_level=logical",
                    "-c", "max_replication_slots=10", "-c", "max_wal_senders=10");

    @Container
    static final GenericContainer<?> CLICKHOUSE = new GenericContainer<>(DockerImageName.parse("clickhouse/clickhouse-server:24.8.5"))
            .withExposedPorts(8123)
            .withEnv("CLICKHOUSE_DB", "shop")
            .withCopyFileToContainer(MountableFile.forClasspathResource("sql/clickhouse-init.sql"),
                    "/docker-entrypoint-initdb.d/01-init.sql");

    static GenericContainer<?> connect;

    @BeforeAll
    static void startConnect() {
        connect = new GenericContainer<>(DockerImageName.parse("debezium/connect:2.7.3.Final"))
                .withNetwork(NETWORK)
                .withExposedPorts(8083)
                .withEnv("GROUP_ID", "it-connect")
                .withEnv("BOOTSTRAP_SERVERS", "kafka:9092")
                .withEnv("CONFIG_STORAGE_TOPIC", "connect_configs_it")
                .withEnv("OFFSET_STORAGE_TOPIC", "connect_offsets_it")
                .withEnv("STATUS_STORAGE_TOPIC", "connect_status_it")
                .withCreateContainerCmdModifier(cmd -> cmd.withName("it-connect-" + UUID.randomUUID()));
        connect.start();
    }

    @AfterAll
    static void stopConnect() {
        if (connect != null) {
            connect.stop();
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url",
                () -> "jdbc:clickhouse://" + CLICKHOUSE.getHost() + ":" + CLICKHOUSE.getMappedPort(8123) + "/shop");
        registry.add("spring.datasource.username", () -> "default");
    }

    @Autowired
    JdbcTemplate jdbc;

    private static Producer<String, String> producer;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @BeforeAll
    static void initProducer() {
        Properties props = new Properties();
        props.put("bootstrap.servers", KAFKA.getBootstrapServers());
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        producer = new KafkaProducer<>(props);
    }

    @AfterAll
    static void closeProducer() {
        producer.close();
    }

    private void registerConnector() throws Exception {
        String connectorJson = """
                {
                  "name": "shop-source-it",
                  "config": {
                    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
                    "database.hostname": "postgres",
                    "database.port": "5432",
                    "database.user": "test",
                    "database.password": "test",
                    "database.dbname": "shop",
                    "topic.prefix": "dbserver1",
                    "table.include.list": "shop.orders",
                    "plugin.name": "pgoutput",
                    "snapshot.mode": "initial",
                    "publication.autocreate.mode": "disabled",
                    "publication.name": "dbz_publication",
                    "key.converter.schemas.enable": "false",
                    "value.converter.schemas.enable": "false",
                    "decimal.handling.mode": "string",
                    "tombstones.on.delete": "true",
                    "heartbeat.interval.ms": "5000"
                  }
                }
                """;
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + connect.getHost() + ":" + connect.getMappedPort(8083) + "/connectors"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(connectorJson))
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isIn(200, 201);
    }

    private void insertOrder(String customer, String amount, String status) throws Exception {
        POSTGRES.execInContainer("psql", "-U", "test", "-d", "shop", "-c",
                "INSERT INTO shop.orders (customer, amount, status) VALUES ('%s', %s, '%s');"
                        .formatted(customer, amount, status));
    }

    private long countInClickHouse() {
        Long count = jdbc.queryForObject("SELECT count() FROM shop.shop_orders FINAL", Long.class);
        return count == null ? 0L : count;
    }

    @Test
    void insertIntoPostgresAppearsInClickHouse() throws Exception {
        // 1. ждём готовности Connect
        Awaitility.await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
            HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder()
                    .uri(URI.create("http://" + connect.getHost() + ":" + connect.getMappedPort(8083) + "/connectors"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(r.statusCode()).isEqualTo(200);
        });

        // 2. регистрируем коннектор
        registerConnector();

        // 3. событие в Postgres -> событие в ClickHouse
        insertOrder("Ivan", "150.50", "PAID");

        Awaitility.await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(countInClickHouse()).isGreaterThanOrEqualTo(1L));
    }

    @Test
    void malformedMessageGoesToDlq() {
        producer.send(new ProducerRecord<>("dbserver1.shop.orders", "999", "not-a-json"));

        Properties props = new Properties();
        props.put("bootstrap.servers", KAFKA.getBootstrapServers());
        props.put("group.id", "it-dlq-check-" + UUID.randomUUID());
        props.put("auto.offset.reset", "earliest");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
            try (KafkaConsumer<String, String> c = new KafkaConsumer<>(props)) {
                c.subscribe(List.of("cdc-dlq"));
                ConsumerRecords<String, String> records = c.poll(Duration.ofSeconds(2));
                assertThat(records.count()).isGreaterThanOrEqualTo(1);
            }
        });
    }
}
