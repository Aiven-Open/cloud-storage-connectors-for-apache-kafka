/*
 * Copyright 2020 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.kafka.connect.s3;

import static io.aiven.kafka.connect.common.config.SinkCommonConfig.FILE_MAX_BYTES;
import static io.aiven.kafka.connect.common.config.SinkCommonConfig.FILE_MAX_RECORDS;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_ACCESS_KEY_ID_CONFIG;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_S3_BUCKET;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_S3_BUCKET_NAME_CONFIG;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_S3_ENDPOINT;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_S3_PREFIX;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_S3_PREFIX_CONFIG;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_S3_REGION;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.AWS_SECRET_ACCESS_KEY_CONFIG;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.OUTPUT_COMPRESSION;
import static io.aiven.kafka.connect.config.s3.S3ConfigFragment.OUTPUT_FIELDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.converters.ByteArrayConverter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;

import io.aiven.kafka.connect.common.config.BackoffPolicyFragmentFixture.BackoffPolicyArgs;
import io.aiven.kafka.connect.common.config.CompressionType;
import io.aiven.kafka.connect.common.config.FileNameFragment;
import io.aiven.kafka.connect.common.config.OutputFormatFragmentFixture.OutputFormatArgs;
import io.aiven.kafka.connect.common.format.ParquetTestDataFixture;
import io.aiven.kafka.connect.s3.config.S3ClientFactory;
import io.aiven.kafka.connect.s3.config.S3SinkConfig;
import io.aiven.kafka.connect.s3.testutils.BucketAccessor;

import com.google.common.collect.Lists;
import edu.umd.cs.findbugs.annotations.NonNull;
import io.findify.s3mock.S3Mock;
import org.assertj.core.util.introspection.FieldSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.LegacyRetryStrategy;
import software.amazon.awssdk.retries.api.internal.backoff.ExponentialDelayWithJitter;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

@ExtendWith(MockitoExtension.class)
@SuppressWarnings({ "PMD.ExcessiveImports", "PMD.TooManyStaticImports", "deprecation" })
final class S3SinkTaskTest {

    private static final String TEST_BUCKET = "test-bucket";

    private static S3Mock s3Api;

    private static S3Client s3Client;

    private static Map<String, String> commonProperties;

    private final ByteArrayConverter byteArrayConverter = new ByteArrayConverter();

    private Map<String, String> properties;

    private static BucketAccessor testBucketAccessor;

    @Mock
    private SinkTaskContext mockedSinkTaskContext;

    final MutableClock testClock = new MutableClock(Instant.now());

    private static final Random RANDOM = new Random();

    @BeforeAll
    public static void setUpClass() {
        final int s3Port = RANDOM.nextInt(10_000) + 10_000;

        s3Api = new S3Mock.Builder().withPort(s3Port).withInMemoryBackend().build();
        s3Api.start();

        commonProperties = Map.of(AWS_ACCESS_KEY_ID_CONFIG, "test_key_id", AWS_SECRET_ACCESS_KEY_CONFIG,
                "test_secret_key", AWS_S3_BUCKET, TEST_BUCKET, AWS_S3_ENDPOINT, "http://localhost:" + s3Port,
                AWS_S3_REGION, "us-west-2", FILE_MAX_BYTES, "0");

        final AwsBasicCredentials awsCreds = AwsBasicCredentials.create(commonProperties.get(AWS_ACCESS_KEY_ID_CONFIG),
                commonProperties.get(AWS_SECRET_ACCESS_KEY_CONFIG));

        s3Client = S3Client.builder()
                .credentialsProvider(StaticCredentialsProvider.create(awsCreds))
                .region(Region.of(commonProperties.get(AWS_S3_REGION)))
                .endpointOverride(URI.create(commonProperties.get(AWS_S3_ENDPOINT)))
                .forcePathStyle(true)
                .build();

        testBucketAccessor = new BucketAccessor(s3Client, TEST_BUCKET);
        testBucketAccessor.createBucket();
    }

    @AfterAll
    public static void tearDownClass() {
        s3Api.stop();
    }

    @BeforeEach
    public void setUp() {
        properties = new HashMap<>(commonProperties);

        s3Client.createBucket(create -> create.bucket(TEST_BUCKET).build());
    }

    @AfterEach
    public void tearDown() {
        s3Client.deleteBucket(delete -> delete.bucket(TEST_BUCKET).build());
    }

    @ParameterizedTest
    @ValueSource(strings = { "none", "gzip", "snappy", "zstd" })
    void testAivenKafkaConnectS3SinkTask(final String compression) throws IOException {
        // Create SinkTask
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compressionType = CompressionType.forName(compression);

        properties.put(OUTPUT_FIELDS, "value,key,timestamp,offset,headers");
        properties.put(AWS_S3_PREFIX, "aiven--");
        properties.put(OUTPUT_COMPRESSION, compression);
        task.start(properties);

        final TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        final Collection<TopicPartition> tps = Collections.singletonList(topicPartition);
        task.open(tps);

        // * Simulate periodical flush() cycle - ensure that data files are written

        // Push batch of records
        final Collection<SinkRecord> sinkRecords = createBatchOfRecord(0, 100);
        task.put(sinkRecords);

        assertKeyDoesNotExist("aiven--test-topic-0-00000000000000000000" + compressionType.extension());

        // Flush data - this is called by Connect on offset.flush.interval
        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(topicPartition, new OffsetAndMetadata(100));
        task.flush(offsets);

        final ConnectHeaders expectedConnectHeaders = createTestHeaders();

        assertThat(s3Client.headObject(head -> head.bucket(TEST_BUCKET)
                .key("aiven--test-topic-0-00000000000000000000" + compressionType.extension())).hasMetadata()).isTrue();

        try (ResponseInputStream<GetObjectResponse> s3Object = s3Client.getObject(get -> get.bucket(TEST_BUCKET)
                .key("aiven--test-topic-0-00000000000000000000" + compressionType.extension()));

                InputStream inputStream = compressionType.decompress(new ByteArrayInputStream(s3Object.readAllBytes()));
                BufferedReader bufferedReader = new BufferedReader(
                        new InputStreamReader(inputStream, StandardCharsets.UTF_8))) {
            for (String line; (line = bufferedReader.readLine()) != null;) { // NOPMD AssignmentInOperand
                final String[] parts = line.split(",");
                final ConnectHeaders actualConnectHeaders = readHeaders(parts[4]);
                assertThat(headersEquals(actualConnectHeaders, expectedConnectHeaders)).isTrue();
            }
        }

        // * Verify that we store data on partition unassignment
        task.put(createBatchOfRecord(100, 200));

        assertKeyDoesNotExist("aiven--test-topic-0-00000000000000000100" + compressionType.extension());
        offsets.clear();
        offsets.put(topicPartition, new OffsetAndMetadata(100));
        task.flush(offsets);

        assertThat(s3Client.headObject(head -> head.bucket(TEST_BUCKET)
                .key("aiven--test-topic-0-00000000000000000100" + compressionType.extension())).hasMetadata()).isTrue();

        // * Verify that we store data on SinkTask shutdown
        task.put(createBatchOfRecord(200, 300));

        assertKeyDoesNotExist("aiven--test-topic-0-00000000000000000200" + compressionType.extension());

        offsets.clear();
        offsets.put(topicPartition, new OffsetAndMetadata(200));
        task.flush(offsets);
        task.stop();

        assertThat(s3Client.headObject(head -> head.bucket(TEST_BUCKET)
                .key("aiven--test-topic-0-00000000000000000200" + compressionType.extension())).hasMetadata()).isTrue();
    }

    private static void assertKeyDoesNotExist(final String key) {
        assertThatThrownBy(() -> {
            s3Client.headObject(head -> head.bucket(S3SinkTaskTest.TEST_BUCKET).key(key));
        }).isInstanceOf(NoSuchKeyException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = { "none", "gzip", "snappy", "zstd" })
    void testS3ConstantPrefix(final String compression) {
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compressionType = CompressionType.forName(compression);

        properties.put(OUTPUT_COMPRESSION, compression);
        properties.put(OUTPUT_FIELDS, "value,key,timestamp,offset");
        properties.put(AWS_S3_PREFIX, "prefix--");
        task.start(properties);

        final TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        final Collection<TopicPartition> tps = Collections.singletonList(topicPartition);
        task.open(tps);

        task.put(createBatchOfRecord(0, 100));

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(topicPartition, new OffsetAndMetadata(100));
        task.flush(offsets);

        assertThat(s3Client.headObject(head -> head.bucket(TEST_BUCKET)
                .key("prefix--test-topic-0-00000000000000000000" + compressionType.extension())).hasMetadata())
                .isTrue();
    }

    @Test
    void setKafkaBackoffTimeout() {
        final S3SinkTask task = new S3SinkTask();
        task.initialize(mockedSinkTaskContext);
        final var props = Map.of(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value",
                OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl", AWS_ACCESS_KEY_ID_CONFIG,
                "AWS_ACCESS_KEY_ID_CONFIG", AWS_SECRET_ACCESS_KEY_CONFIG, "AWS_SECRET_ACCESS_KEY_CONFIG",
                AWS_S3_BUCKET_NAME_CONFIG, "aws-s3-bucket-name-config",
                BackoffPolicyArgs.KAFKA_RETRY_BACKOFF_MS_CONFIG.key(), "3000");
        task.start(props);

        verify(mockedSinkTaskContext).timeout(3000L);
    }

    @Test
    void skipKafkaBackoffTimeout() {
        final S3SinkTask task = new S3SinkTask();
        task.initialize(mockedSinkTaskContext);
        final var props = Map.of(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value",
                OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl", AWS_ACCESS_KEY_ID_CONFIG,
                "AWS_ACCESS_KEY_ID_CONFIG", AWS_SECRET_ACCESS_KEY_CONFIG, "AWS_SECRET_ACCESS_KEY_CONFIG",
                AWS_S3_BUCKET_NAME_CONFIG, "aws-s3-bucket-name-config");
        task.start(props);

        verify(mockedSinkTaskContext, never()).timeout(any(Long.class));
    }

    @Test
    void setupDefaultS3Policy() {
        final S3SinkTask task = new S3SinkTask();
        task.initialize(mockedSinkTaskContext);
        final var props = Map.of(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value",
                OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl", AWS_ACCESS_KEY_ID_CONFIG,
                "AWS_ACCESS_KEY_ID_CONFIG", AWS_SECRET_ACCESS_KEY_CONFIG, "AWS_SECRET_ACCESS_KEY_CONFIG",
                AWS_S3_BUCKET_NAME_CONFIG, "aws-s3-bucket-name-config");
        task.start(props);

        try (S3Client s3Client = FieldSupport.EXTRACTION.fieldValue("s3Client", S3Client.class, task)) {
            final var s3RetryPolicy = s3Client.serviceClientConfiguration().overrideConfiguration();
            final var retryStrategy = (LegacyRetryStrategy) s3RetryPolicy.retryStrategy().orElse(null); // NOPMD close()
                                                                                                        // resource

            assertThat(retryStrategy).isNotNull();
            // TODO Backoff strategy has changed between 1.x and 2.x should we reconsider?
            final var exponentialDelayWithJitter = FieldSupport.EXTRACTION.fieldValue("backoffStrategy",
                    ExponentialDelayWithJitter.class, retryStrategy);

            assertThat(exponentialDelayWithJitter).isNotNull();
            final var defaultDelay = FieldSupport.EXTRACTION.fieldValue("baseDelay", Duration.class,
                    exponentialDelayWithJitter);
            final var defaultMaxDelay = FieldSupport.EXTRACTION.fieldValue("maxDelay", Duration.class,
                    exponentialDelayWithJitter);
            final var maxRetries = FieldSupport.EXTRACTION.fieldValue("maxAttempts", Integer.class, retryStrategy);
            assertThat(maxRetries).isEqualTo(S3SinkConfig.S3_RETRY_BACKOFF_MAX_RETRIES_DEFAULT);
            assertThat(defaultDelay.toMillis()).isEqualTo(S3SinkConfig.AWS_S3_RETRY_BACKOFF_DELAY_MS_DEFAULT);
            assertThat(defaultMaxDelay.toMillis()).isEqualTo(S3SinkConfig.AWS_S3_RETRY_BACKOFF_MAX_DELAY_MS_DEFAULT);
        }
    }

    @Test
    void setupCustomS3Policy() {
        final S3SinkTask task = new S3SinkTask();
        task.initialize(mockedSinkTaskContext);
        final var props = Map.of(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value",
                OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl", AWS_ACCESS_KEY_ID_CONFIG,
                "AWS_ACCESS_KEY_ID_CONFIG", AWS_SECRET_ACCESS_KEY_CONFIG, "AWS_SECRET_ACCESS_KEY_CONFIG",
                AWS_S3_BUCKET_NAME_CONFIG, "the-bucket", "aws.s3.backoff.delay.ms", "1", "aws.s3.backoff.max.delay.ms",
                "2", "aws.s3.backoff.max.retries", "3");
        task.start(props);

        try (S3Client s3Client = FieldSupport.EXTRACTION.fieldValue("s3Client", S3Client.class, task)) {
            final var s3RetryPolicy = s3Client.serviceClientConfiguration().overrideConfiguration();
            final var retryStrategy = (LegacyRetryStrategy) s3RetryPolicy.retryStrategy().orElse(null);// NOPMD close()
                                                                                                       // resource
            assertThat(retryStrategy).isNotNull();
            final var exponentialDelayWithJitter = FieldSupport.EXTRACTION.fieldValue("backoffStrategy",
                    ExponentialDelayWithJitter.class, retryStrategy);

            assertThat(exponentialDelayWithJitter).isNotNull();
            final var defaultDelay = FieldSupport.EXTRACTION.fieldValue("baseDelay", Duration.class,
                    exponentialDelayWithJitter);
            final var defaultMaxDelay = FieldSupport.EXTRACTION.fieldValue("maxDelay", Duration.class,
                    exponentialDelayWithJitter);
            final var maxRetries = FieldSupport.EXTRACTION.fieldValue("maxAttempts", Integer.class, retryStrategy);
            assertThat(maxRetries).isEqualTo(3);

            assertThat(defaultDelay.toMillis()).isOne();
            assertThat(defaultMaxDelay.toMillis()).isEqualTo(2);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "none", "gzip", "snappy", "zstd" })
    void testS3UtcDatePrefix(final String compression) {
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compressionType = CompressionType.forName(compression);

        properties.put(OUTPUT_COMPRESSION, compression);
        properties.put(OUTPUT_FIELDS, "value,key,timestamp,offset");
        properties.put(AWS_S3_PREFIX, "prefix-{{ utc_date }}--");
        task.start(properties);

        final TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        final Collection<TopicPartition> tps = Collections.singletonList(topicPartition);
        task.open(tps);

        task.put(createBatchOfRecord(0, 100));

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(topicPartition, new OffsetAndMetadata(100));
        task.flush(offsets);

        final String expectedFileName = String.format(
                "prefix-%s--test-topic-0-00000000000000000000" + compressionType.extension(),
                ZonedDateTime.now(ZoneId.of("UTC")).format(DateTimeFormatter.ISO_LOCAL_DATE));
        assertThat(s3Client.headObject(HeadObjectRequest.builder().bucket(TEST_BUCKET).key(expectedFileName).build())
                .hasMetadata()).isTrue();

        task.stop();
    }

    @ParameterizedTest
    @ValueSource(strings = { "none", "gzip", "snappy", "zstd" })
    void testS3LocalDatePrefix(final String compression) {
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compressionType = CompressionType.forName(compression);

        properties.put(OUTPUT_COMPRESSION, compression);
        properties.put(OUTPUT_FIELDS, "value,key,timestamp,offset");
        properties.put(AWS_S3_PREFIX, "prefix-{{ local_date }}--");
        task.start(properties);

        final TopicPartition topicPartition = new TopicPartition("test-topic", 0);
        final Collection<TopicPartition> tps = Collections.singletonList(topicPartition);
        task.open(tps);

        task.put(createBatchOfRecord(0, 100));

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(topicPartition, new OffsetAndMetadata(100));
        task.flush(offsets);

        final String expectedFileName = String.format(
                "prefix-%s--test-topic-0-00000000000000000000" + compressionType.extension(),
                LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE));
        final HeadObjectResponse headObject = s3Client
                .headObject(HeadObjectRequest.builder().bucket(TEST_BUCKET).key(expectedFileName).build());
        assertThat(headObject.hasMetadata()).isTrue();

        task.stop();
    }

    @Test
    void failedForStringValuesByDefault() {
        final S3SinkTask task = new S3SinkTask();

        FileNameFragment.setter(properties).fileCompression(CompressionType.NONE);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value");
        properties.put(AWS_S3_PREFIX_CONFIG, "any_prefix");
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStringValueSchema("topic0", 0, "key0", "value0", 10, 1000),
                createRecordWithStringValueSchema("topic0", 1, "key1", "value1", 20, 1001),
                createRecordWithStringValueSchema("topic1", 0, "key2", "value2", 30, 1002)

        );
        // This can have the error throw here if in debug mode, as it is when writing to S3 that it throws
        // So the default 10 seconds to wait before writing can cause it to throw on the put
        task.put(records);
        assertThatThrownBy(() -> task.flush(null)).isInstanceOf(ConnectException.class)
                .hasMessage("Record value schema type must be BYTES, STRING given");
    }

    @Test
    void supportStringValuesForJsonL() throws IOException {
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compression = CompressionType.NONE;
        FileNameFragment.setter(properties).fileCompression(compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStringValueSchema("topic0", 0, "key0", "value0", 10, 1000),
                createRecordWithStringValueSchema("topic0", 1, "key1", "value1", 20, 1001),
                createRecordWithStringValueSchema("topic1", 0, "key2", "value2", 30, 1002));

        final TopicPartition tp00 = new TopicPartition("topic0", 0);
        final TopicPartition tp01 = new TopicPartition("topic0", 1);
        final TopicPartition tp10 = new TopicPartition("topic1", 0);
        final Collection<TopicPartition> tps = List.of(tp00, tp01, tp10);
        task.open(tps);

        task.put(records);

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(tp00, new OffsetAndMetadata(10));
        offsets.put(tp01, new OffsetAndMetadata(20));
        offsets.put(tp10, new OffsetAndMetadata(30));
        task.flush(offsets);

        final List<String> expectedBlobs = Lists.newArrayList(
                "prefix-topic0-0-00000000000000000010" + compression.extension(),
                "prefix-topic0-1-00000000000000000020" + compression.extension(),
                "prefix-topic1-0-00000000000000000030" + compression.extension());

        for (final String blobName : expectedBlobs) {
            assertThat(testBucketAccessor.doesObjectExist(blobName)).isTrue();
        }

        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000010", compression))
                .containsExactly("{\"value\":\"value0\",\"key\":\"key0\"}");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000020", compression))
                .containsExactly("{\"value\":\"value1\",\"key\":\"key1\"}");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000030", compression))
                .containsExactly("{\"value\":\"value2\",\"key\":\"key2\"}");
    }

    @Test
    void failedForStructValuesByDefault() {
        final S3SinkTask task = new S3SinkTask();

        FileNameFragment.setter(properties).fileCompression(CompressionType.NONE);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStructValueSchema("topic0", 0, "key0", "name0", 10, 1000),
                createRecordWithStructValueSchema("topic0", 1, "key1", "name1", 20, 1001),
                createRecordWithStructValueSchema("topic1", 0, "key2", "name2", 30, 1002));
        // This can have the error throw here if in debug mode, as it is when writing to S3 that it throws
        // So the default 10 seconds to wait before writing can cause it to throw on the put
        task.put(records);
        assertThatThrownBy(() -> task.flush(null)).isInstanceOf(ConnectException.class)
                .hasMessage("Record value schema type must be BYTES, STRUCT given");

    }

    @Test
    void supportStructValuesForJsonL() throws IOException {
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compression = CompressionType.NONE;
        FileNameFragment.setter(properties).fileCompression(compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStructValueSchema("topic0", 0, "key0", "name0", 10, 1000),
                createRecordWithStructValueSchema("topic0", 1, "key1", "name1", 20, 1001),
                createRecordWithStructValueSchema("topic1", 0, "key2", "name2", 30, 1002)

        );
        final TopicPartition tp00 = new TopicPartition("topic0", 0);
        final TopicPartition tp01 = new TopicPartition("topic0", 1);
        final TopicPartition tp10 = new TopicPartition("topic1", 0);
        final Collection<TopicPartition> tps = List.of(tp00, tp01, tp10);
        task.open(tps);

        task.put(records);

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(tp00, new OffsetAndMetadata(10));
        offsets.put(tp01, new OffsetAndMetadata(20));
        offsets.put(tp10, new OffsetAndMetadata(30));
        task.flush(offsets);

        final List<String> expectedBlobs = Lists.newArrayList(
                "prefix-topic0-0-00000000000000000010" + compression.extension(),
                "prefix-topic0-1-00000000000000000020" + compression.extension(),
                "prefix-topic1-0-00000000000000000030" + compression.extension());

        for (final String blobName : expectedBlobs) {
            assertThat(testBucketAccessor.doesObjectExist(blobName)).isTrue();
        }

        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000010", compression))
                .containsExactly("{\"value\":{\"name\":\"name0\"},\"key\":\"key0\"}");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000020", compression))
                .containsExactly("{\"value\":{\"name\":\"name1\"},\"key\":\"key1\"}");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000030", compression))
                .containsExactly("{\"value\":{\"name\":\"name2\"},\"key\":\"key2\"}");
    }

    @Test
    void supportUnwrappedJsonEnvelopeForStructAndJsonL() throws IOException {
        final CompressionType compression = CompressionType.NONE;
        FileNameFragment.setter(properties).fileCompression(compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_ENVELOPE_CONFIG.key(), "false");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "jsonl");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");

        final S3SinkTask task = new S3SinkTask();
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStructValueSchema("topic0", 0, "key0", "name0", 10, 1000),
                createRecordWithStructValueSchema("topic0", 1, "key1", "name1", 20, 1001),
                createRecordWithStructValueSchema("topic1", 0, "key2", "name2", 30, 1002));

        final TopicPartition tp00 = new TopicPartition("topic0", 0);
        final TopicPartition tp01 = new TopicPartition("topic0", 1);
        final TopicPartition tp10 = new TopicPartition("topic1", 0);
        final Collection<TopicPartition> tps = List.of(tp00, tp01, tp10);
        task.open(tps);

        task.put(records);

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(tp00, new OffsetAndMetadata(10));
        offsets.put(tp01, new OffsetAndMetadata(20));
        offsets.put(tp10, new OffsetAndMetadata(30));
        task.flush(offsets);

        final List<String> expectedBlobs = Lists.newArrayList(
                "prefix-topic0-0-00000000000000000010" + compression.extension(),
                "prefix-topic0-1-00000000000000000020" + compression.extension(),
                "prefix-topic1-0-00000000000000000030" + compression.extension());
        assertThat(expectedBlobs).allMatch(blobName -> testBucketAccessor.doesObjectExist(blobName));

        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000010", compression))
                .containsExactly("{\"name\":\"name0\"}");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000020", compression))
                .containsExactly("{\"name\":\"name1\"}");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000030", compression))
                .containsExactly("{\"name\":\"name2\"}");
    }

    @Test
    void supportStructValuesForClassicJson() throws IOException {
        final S3SinkTask task = new S3SinkTask();

        final CompressionType compression = CompressionType.NONE;
        FileNameFragment.setter(properties).fileCompression(compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "key,value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "json");
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStructValueSchema("topic0", 0, "key0", "name0", 10, 1000),
                createRecordWithStructValueSchema("topic0", 1, "key1", "name1", 20, 1001),
                createRecordWithStructValueSchema("topic1", 0, "key2", "name2", 30, 1002));

        task.put(records);
        task.flush(null);

        final List<String> expectedBlobs = Lists.newArrayList("topic0-0-10" + compression.extension(),
                "topic0-1-20" + compression.extension(), "topic1-0-30" + compression.extension());
        for (final String blobName : expectedBlobs) {
            assertThat(testBucketAccessor.doesObjectExist(blobName)).isTrue();
        }

        assertThat(testBucketAccessor.readLines("topic0-0-10", compression)).containsExactly("[",
                "{\"value\":{\"name\":\"name0\"},\"key\":\"key0\"}", "]");
        assertThat(testBucketAccessor.readLines("topic0-1-20", compression)).containsExactly("[",
                "{\"value\":{\"name\":\"name1\"},\"key\":\"key1\"}", "]");
        assertThat(testBucketAccessor.readLines("topic1-0-30", compression)).containsExactly("[",
                "{\"value\":{\"name\":\"name2\"},\"key\":\"key2\"}", "]");
    }

    @Test
    void supportUnwrappedJsonEnvelopeForStructAndClassicJson() throws IOException {
        final CompressionType compression = CompressionType.NONE;
        FileNameFragment.setter(properties).fileCompression(compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_ENVELOPE_CONFIG.key(), "false");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "json");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");

        final S3SinkTask task = new S3SinkTask();
        task.start(properties);

        final List<SinkRecord> records = List.of(
                createRecordWithStructValueSchema("topic0", 0, "key0", "name0", 10, 1000),
                createRecordWithStructValueSchema("topic0", 1, "key1", "name1", 20, 1001),
                createRecordWithStructValueSchema("topic1", 0, "key2", "name2", 30, 1002));

        final TopicPartition tp00 = new TopicPartition("topic0", 0);
        final TopicPartition tp01 = new TopicPartition("topic0", 1);
        final TopicPartition tp10 = new TopicPartition("topic1", 0);
        final Collection<TopicPartition> tps = List.of(tp00, tp01, tp10);
        task.open(tps);

        task.put(records);

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(tp00, new OffsetAndMetadata(10));
        offsets.put(tp01, new OffsetAndMetadata(20));
        offsets.put(tp10, new OffsetAndMetadata(30));
        task.flush(offsets);

        final List<String> expectedBlobs = Lists.newArrayList(
                "prefix-topic0-0-00000000000000000010" + compression.extension(),
                "prefix-topic0-1-00000000000000000020" + compression.extension(),
                "prefix-topic1-0-00000000000000000030" + compression.extension());
        assertThat(expectedBlobs).allMatch(blobName -> testBucketAccessor.doesObjectExist(blobName));

        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000010", compression))
                .containsExactly("[", "{\"name\":\"name0\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000020", compression))
                .containsExactly("[", "{\"name\":\"name1\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000030", compression))
                .containsExactly("[", "{\"name\":\"name2\"}", "]");
    }

    @Test
    void createS3ClientFromFactoryOnStart() {
        final S3SinkTask task = new S3SinkTask();

        final S3ClientFactory mockedFactory = Mockito.mock(S3ClientFactory.class);
        try (S3Client s3ClientMock = Mockito.mock(S3Client.class)) {

            task.s3ClientFactory = mockedFactory;
            when(mockedFactory.createAmazonS3Client(any(S3SinkConfig.class))).thenReturn(s3ClientMock);

            task.start(properties);

            verify(mockedFactory, times(1)).createAmazonS3Client(any(S3SinkConfig.class));
        }
    }

    @Test
    void closeS3ClientOnStop() {
        final S3SinkTask task = new S3SinkTask();

        final S3ClientFactory mockedFactory = Mockito.mock(S3ClientFactory.class);
        try (S3Client s3ClientMock = Mockito.mock(S3Client.class)) {

            task.s3ClientFactory = mockedFactory;
            when(mockedFactory.createAmazonS3Client(any(S3SinkConfig.class))).thenReturn(s3ClientMock);

            task.start(properties);
            task.stop();

            verify(s3ClientMock, times(1)).close();
        }
    }

    @Test
    void mutliPartUploadWriteOnlyExpectedRecordsAndFilesToS3() throws IOException {
        final String compression = "none";
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_ENVELOPE_CONFIG.key(), "false");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "json");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{topic}}-{{partition}}-{{start_offset}}");

        final S3SinkTask task = new S3SinkTask();
        task.start(properties);
        int timestamp = 1000;
        int offset1 = 10;
        int offset2 = 20;
        int offset3 = 30;
        final List<List<SinkRecord>> allRecords = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            allRecords.add(
                    List.of(createRecordWithStructValueSchema("topic0", 0, "key0", "name0", offset1++, timestamp++),
                            createRecordWithStructValueSchema("topic0", 1, "key1", "name1", offset2++, timestamp++),
                            createRecordWithStructValueSchema("topic1", 0, "key2", "name2", offset3++, timestamp++)));
        }
        final TopicPartition tp00 = new TopicPartition("topic0", 0);
        final TopicPartition tp01 = new TopicPartition("topic0", 1);
        final TopicPartition tp10 = new TopicPartition("topic1", 0);
        final Collection<TopicPartition> tps = List.of(tp00, tp01, tp10);
        task.open(tps);

        allRecords.forEach(task::put);

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(tp00, new OffsetAndMetadata(offset1));
        offsets.put(tp01, new OffsetAndMetadata(offset2));
        offsets.put(tp10, new OffsetAndMetadata(offset3));
        task.flush(offsets);

        final CompressionType compressionType = CompressionType.forName(compression);

        List<String> expectedBlobs = Lists.newArrayList(
                "prefix-topic0-0-00000000000000000010" + compressionType.extension(),
                "prefix-topic0-1-00000000000000000020" + compressionType.extension(),
                "prefix-topic1-0-00000000000000000030" + compressionType.extension());
        assertThat(expectedBlobs).allMatch(blobName -> testBucketAccessor.doesObjectExist(blobName));

        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000010", compressionType))
                .containsExactly("[", "{\"name\":\"name0\"},", "{\"name\":\"name0\"},", "{\"name\":\"name0\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000020", compressionType))
                .containsExactly("[", "{\"name\":\"name1\"},", "{\"name\":\"name1\"},", "{\"name\":\"name1\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000030", compressionType))
                .containsExactly("[", "{\"name\":\"name2\"},", "{\"name\":\"name2\"},", "{\"name\":\"name2\"}", "]");
        // Reset and send another batch of records to S3
        allRecords.clear();
        for (int i = 0; i < 3; i++) {
            allRecords.add(
                    List.of(createRecordWithStructValueSchema("topic0", 0, "key0", "name0", offset1++, timestamp++),
                            createRecordWithStructValueSchema("topic0", 1, "key1", "name1", offset2++, timestamp++),
                            createRecordWithStructValueSchema("topic1", 0, "key2", "name2", offset3++, timestamp++)));
        }
        allRecords.forEach(task::put);
        offsets.clear();
        offsets.put(tp00, new OffsetAndMetadata(offset1));
        offsets.put(tp01, new OffsetAndMetadata(offset2));
        offsets.put(tp10, new OffsetAndMetadata(offset3));
        task.flush(offsets);
        expectedBlobs.clear();
        expectedBlobs = Lists.newArrayList("prefix-topic0-0-00000000000000000010" + compressionType.extension(),
                "prefix-topic0-1-00000000000000000020" + compressionType.extension(),
                "prefix-topic1-0-00000000000000000030" + compressionType.extension(),
                "prefix-topic0-0-00000000000000000013" + compressionType.extension(),
                "prefix-topic0-1-00000000000000000023" + compressionType.extension(),
                "prefix-topic1-0-00000000000000000033" + compressionType.extension());
        assertThat(expectedBlobs).allMatch(blobName -> testBucketAccessor.doesObjectExist(blobName));

    }

    @Test
    void mutliPartUploadUsingKeyPartitioning() throws IOException {
        final String compression = "none";
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, compression);
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "value");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_ENVELOPE_CONFIG.key(), "false");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "json");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");
        // Compact/key 'mode' value only updated
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{key}}-{{topic}}");

        final S3SinkTask task = new S3SinkTask();
        task.start(properties);
        int timestamp = 1000;
        int offset1 = 10;
        int offset2 = 20;
        int offset3 = 30;
        final List<List<SinkRecord>> allRecords = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            allRecords.add(List.of(
                    createRecordWithStructValueSchema("topic0", 0, "key0", "name0" + i, offset1++, timestamp++),
                    createRecordWithStructValueSchema("topic0", 1, "key1", "name1" + i, offset2++, timestamp++),
                    createRecordWithStructValueSchema("topic1", 0, "key2", "name2" + i, offset3++, timestamp++)));
        }
        final TopicPartition tp00 = new TopicPartition("topic0", 0);
        final TopicPartition tp01 = new TopicPartition("topic0", 1);
        final TopicPartition tp10 = new TopicPartition("topic1", 0);
        final Collection<TopicPartition> tps = List.of(tp00, tp01, tp10);
        task.open(tps);

        allRecords.forEach(task::put);

        final Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        offsets.put(tp00, new OffsetAndMetadata(offset1));
        offsets.put(tp01, new OffsetAndMetadata(offset2));
        offsets.put(tp10, new OffsetAndMetadata(offset3));
        task.flush(offsets);

        final CompressionType compressionType = CompressionType.forName(compression);

        List<String> expectedBlobs = Lists.newArrayList(
                "prefix-topic0-0-00000000000000000012" + compressionType.extension(),
                "prefix-topic0-1-00000000000000000022" + compressionType.extension(),
                "prefix-topic1-0-00000000000000000032" + compressionType.extension());

        assertThat(expectedBlobs).allMatch(blobName -> testBucketAccessor.doesObjectExist(blobName));

        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000012", compressionType))
                .containsExactly("[", "{\"name\":\"name02\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000022", compressionType))
                .containsExactly("[", "{\"name\":\"name12\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000032", compressionType))
                .containsExactly("[", "{\"name\":\"name22\"}", "]");
        // Reset and send another batch of records to S3
        allRecords.clear();
        for (int i = 0; i < 3; i++) {
            allRecords.add(List.of(
                    createRecordWithStructValueSchema("topic0", 0, "key0", "name01" + i, offset1++, timestamp++),
                    createRecordWithStructValueSchema("topic0", 1, "key1", "name11" + i, offset2++, timestamp++),
                    createRecordWithStructValueSchema("topic1", 0, "key2", "name21" + i, offset3++, timestamp++)));
        }
        allRecords.forEach(task::put);
        offsets.clear();
        offsets.put(tp00, new OffsetAndMetadata(offset1));
        offsets.put(tp01, new OffsetAndMetadata(offset2));
        offsets.put(tp10, new OffsetAndMetadata(offset3));
        task.flush(offsets);
        expectedBlobs.clear();

        expectedBlobs = Lists.newArrayList("prefix-topic0-0-00000000000000000015" + compressionType.extension(),
                "prefix-topic0-1-00000000000000000025" + compressionType.extension(),
                "prefix-topic1-0-00000000000000000035" + compressionType.extension());
        assertThat(expectedBlobs).allMatch(blobName -> testBucketAccessor.doesObjectExist(blobName));
        assertThat(testBucketAccessor.readLines("prefix-topic0-0-00000000000000000015", compressionType))
                .containsExactly("[", "{\"name\":\"name012\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic0-1-00000000000000000025", compressionType))
                .containsExactly("[", "{\"name\":\"name112\"}", "]");
        assertThat(testBucketAccessor.readLines("prefix-topic1-0-00000000000000000035", compressionType))
                .containsExactly("[", "{\"name\":\"name212\"}", "]");

    }

    @Test
    void noWriteWhenUnderThresholds() {
        final S3Client s3Client = getS3ClientForpartUploadAndCompletion(); // NOPMD close resource after use this is a
                                                                           // mock
        // Buffered size < S3_WRITE_BUFFER_SIZE_BYTES_PER_TASK AND time < S3_WRITE_INTERVAL_MS -> no write.
        final S3SinkTask task = new S3SinkTask(properties, s3Client, testClock);
        task.put(Collections.singletonList(createRecord("topic0", 0, "key0", "value0", 0, 1000)));
        verify(s3Client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));

        // The remaining buffered records are only written out on flush().
        task.flush(null);
        verify(s3Client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    }

    @NonNull
    private static S3Client getS3ClientForpartUploadAndCompletion() {
        final S3Client s3Client = Mockito.mock(S3Client.class); // NOPMD close resource after use this is a mock
        when(s3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
                .thenReturn(CreateMultipartUploadResponse.builder().key("abcd-efg").uploadId("12234").build());
        when(s3Client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
                .thenReturn(UploadPartResponse.builder().eTag("etag").build());
        return s3Client;
    }

    @Test
    void writeWhenTimeThresholdExceeded() {
        final S3Client s3Client = getS3ClientForpartUploadAndCompletion(); // NOPMD close resource after use this is a
                                                                           // mock
        // Time interval > S3_WRITE_INTERVAL_MS -> trigger write during put().
        final MutableClock testClock = new MutableClock(Instant.now());
        final S3SinkTask task = new S3SinkTask(properties, s3Client, testClock);
        task.initialize(mockedSinkTaskContext);

        task.put(Collections.singletonList(createRecord("topic0", 0, "key0", "value0", 0, 1000)));
        verify(s3Client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class)); // buffered, not
                                                                                                      // written

        testClock.advance(Duration.ofSeconds(11));

        task.put(Collections.singletonList(createRecord("topic0", 0, "key1", "value1", 1, 1001)));
        verify(s3Client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class)); // written during
                                                                                                      // flush()

        task.flush(null);
        verify(s3Client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class)); // written during
    }

    @Test
    void parquetFileKeepsAllRecordsWhenWrittenMoreThanOnceBeforeFlush(@TempDir final Path tmpDir) throws IOException {
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, "none");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_FIELDS_CONFIG.key(), "value,offset");
        properties.put(OutputFormatArgs.FORMAT_OUTPUT_TYPE_CONFIG.key(), "parquet");
        properties.put(AWS_S3_PREFIX_CONFIG, "prefix-");
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{topic}}-{{partition}}-{{start_offset}}");
        final S3SinkTask task = new S3SinkTask(properties, s3Client, testClock);
        task.initialize(mockedSinkTaskContext);

        task.put(List.of(createRecord("topic0", 0, "key0", "value0", 10, 1000)));
        testClock.advance(Duration.ofSeconds(11));
        // the write interval has passed, so the file is first written during put()
        task.put(List.of(createRecord("topic0", 0, "key1", "value1", 11, 1001)));
        testClock.advance(Duration.ofSeconds(11));
        // and written again before the flush
        task.put(List.of(createRecord("topic0", 0, "key2", "value2", 12, 1002)));
        task.flush(null);

        final byte[] parquetBytes = testBucketAccessor.readBytes("prefix-topic0-0-00000000000000000010");
        assertThat(ParquetTestDataFixture.readRecords(tmpDir, parquetBytes)).extracting(record -> record.get("offset"))
                .containsExactly(10L, 11L, 12L);
    }

    @Test
    void shouldRequestCommitWhenMaxRecordsPerFileExceeded() {
        properties.put(FILE_MAX_RECORDS, "2");
        final S3SinkTask task = new S3SinkTask(properties, s3Client, testClock);
        task.initialize(mockedSinkTaskContext);

        task.put(Collections.singletonList(createRecord("topic0", 0, "key0", "val0", 10, 1000)));
        verify(mockedSinkTaskContext, never()).requestCommit();

        task.put(Collections.singletonList(createRecord("topic0", 0, "key1", "val1", 11, 1001)));

        // Verify the signal was sent to the Worker.
        verify(mockedSinkTaskContext).requestCommit();
    }

    @Test
    void closesWriterWhenMaxRecordsPerFileReached() throws IOException {
        properties.put(FILE_MAX_RECORDS, "2");
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, "none");
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{topic}}-{{partition}}-{{start_offset}}");
        properties.put(OUTPUT_FIELDS, "value");
        final AtomicInteger openUploads = new AtomicInteger();
        final S3SinkTask task = new S3SinkTask(properties, uploadCountingS3Client(openUploads, new AtomicInteger()),
                testClock);
        task.initialize(mockedSinkTaskContext);

        task.put(List.of(createRecord("topic0", 0, "key0", "value0", 10, 1000),
                createRecord("topic0", 1, "key1", "value1", 20, 1001),
                createRecord("topic0", 0, "key2", "value2", 11, 1002)));

        // The full file's upload is completed right away; the other partition's file stays buffered.
        assertThat(testBucketAccessor.listObjects()).containsExactly("topic0-0-10");
        assertThat(testBucketAccessor.readAndDecodeLines("topic0-0-10", CompressionType.NONE, 0))
                .containsExactly(List.of("topic0value0"), List.of("topic0value2"));
        assertThat(openUploads.get()).isZero();
        assertThat(FieldSupport.EXTRACTION.fieldValue("s3ObjectWriters", Map.class, task)).isEmpty();
        verify(mockedSinkTaskContext).requestCommit();

        // The next record for that partition starts a new file; the completed one is left untouched.
        task.put(List.of(createRecord("topic0", 0, "key3", "value3", 12, 1003)));
        task.flush(null);

        assertThat(testBucketAccessor.listObjects()).containsExactlyInAnyOrder("topic0-0-10", "topic0-0-12",
                "topic0-1-20");
        assertThat(testBucketAccessor.readAndDecodeLines("topic0-0-10", CompressionType.NONE, 0))
                .containsExactly(List.of("topic0value0"), List.of("topic0value2"));
        assertThat(testBucketAccessor.readAndDecodeLines("topic0-0-12", CompressionType.NONE, 0))
                .containsExactly(List.of("topic0value3"));
        assertThat(testBucketAccessor.readAndDecodeLines("topic0-1-20", CompressionType.NONE, 0))
                .containsExactly(List.of("topic0value1"));
        assertThat(openUploads.get()).isZero();
        assertThat(FieldSupport.EXTRACTION.fieldValue("s3ObjectWriters", Map.class, task)).isEmpty();
    }

    @Test
    void maxRecordsPerFileReachedAcrossInterimWrite() throws IOException {
        properties.put(FILE_MAX_RECORDS, "3");
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, "none");
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{topic}}-{{partition}}-{{start_offset}}");
        properties.put(OUTPUT_FIELDS, "value");
        final AtomicInteger openUploads = new AtomicInteger();
        final S3SinkTask task = new S3SinkTask(properties, uploadCountingS3Client(openUploads, new AtomicInteger()),
                testClock);
        task.initialize(mockedSinkTaskContext);

        task.put(List.of(createRecord("topic0", 0, "key0", "value0", 10, 1000)));
        testClock.advance(Duration.ofSeconds(11));
        // Interim write: records are streamed to the open writer, but the file is not finished yet.
        task.put(List.of(createRecord("topic0", 0, "key1", "value1", 11, 1001)));
        assertThat(FieldSupport.EXTRACTION.fieldValue("s3ObjectWriters", Map.class, task))
                .containsOnlyKeys("topic0-0-10");

        task.put(List.of(createRecord("topic0", 0, "key2", "value2", 12, 1002)));

        assertThat(testBucketAccessor.listObjects()).containsExactly("topic0-0-10");
        assertThat(testBucketAccessor.readAndDecodeLines("topic0-0-10", CompressionType.NONE, 0))
                .containsExactly(List.of("topic0value0"), List.of("topic0value1"), List.of("topic0value2"));
        assertThat(openUploads.get()).isZero();
        assertThat(FieldSupport.EXTRACTION.fieldValue("s3ObjectWriters", Map.class, task)).isEmpty();
    }

    @Test
    void shouldRequestCommitWhenMaxBytesPerFileExceeded() {
        properties.put(FILE_MAX_BYTES, "100");
        final S3SinkTask task = new S3SinkTask(properties, s3Client, testClock);
        task.initialize(mockedSinkTaskContext);

        final byte[] largeValue = new byte[40];
        final SinkRecord record = new SinkRecord("topic0", 0, Schema.STRING_SCHEMA, "key", Schema.BYTES_SCHEMA,
                largeValue, 10, 1000L, TimestampType.CREATE_TIME);

        task.put(Collections.singletonList(record));
        verify(mockedSinkTaskContext, never()).requestCommit();

        task.put(Collections.singletonList(record));

        // Verify the threshold check triggered the request.
        verify(mockedSinkTaskContext).requestCommit();
    }

    @Test
    void shouldNotRequestCommitWhenOneRecordPerFileIsActive() {
        properties.put("file.name.template", "{{key}}");
        properties.put(FILE_MAX_RECORDS, "1");
        properties.put(FILE_MAX_BYTES, "100");
        final S3SinkTask task = new S3SinkTask(properties, s3Client, testClock);
        task.initialize(mockedSinkTaskContext);

        final byte[] largeValue = new byte[40];
        final SinkRecord record = new SinkRecord("topic0", 0, Schema.STRING_SCHEMA, "key", Schema.BYTES_SCHEMA,
                largeValue, 10, 1000L, TimestampType.CREATE_TIME);

        task.put(Collections.singletonList(record));
        verify(mockedSinkTaskContext, never()).requestCommit();

        task.put(Collections.singletonList(record));
        verify(mockedSinkTaskContext, never()).requestCommit();
    }

    @Test
    void oneRecordPerFileKeepsAtMostOneWriterOpen() throws IOException {
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, "none");
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{key}}");
        properties.put(OUTPUT_FIELDS, "key,value");

        final AtomicInteger openUploads = new AtomicInteger();
        final AtomicInteger maxOpenUploads = new AtomicInteger();
        final S3SinkTask task = new S3SinkTask(properties, uploadCountingS3Client(openUploads, maxOpenUploads),
                testClock);
        task.put(IntStream.range(0, 10)
                .mapToObj(i -> createRecordWithStringKey("topic0", 0, "key" + i, "value" + i, i, 1000 + i))
                .collect(Collectors.toList()));
        task.flush(null);

        assertThat(maxOpenUploads.get()).isEqualTo(1);
        assertThat(openUploads.get()).isZero();
        for (int i = 0; i < 10; i++) {
            assertThat(testBucketAccessor.readAndDecodeLines("key" + i, CompressionType.NONE, 0, 1))
                    .containsExactly(List.of("key" + i, "topic0value" + i));
        }
    }

    @Test
    void failedWritesAmongMultipleFilesCloseTheirWriters() throws IOException {
        properties.put(FileNameFragment.FILE_COMPRESSION_TYPE_CONFIG, "none");
        properties.put(FileNameFragment.FILE_NAME_TEMPLATE_CONFIG, "{{key}}");
        properties.put(OUTPUT_FIELDS, "key,value");

        final AtomicInteger openUploads = new AtomicInteger();
        final AtomicInteger maxOpenUploads = new AtomicInteger();
        final S3SinkTask task = new S3SinkTask(properties, uploadCountingS3Client(openUploads, maxOpenUploads),
                testClock);
        task.put(List.of(createRecordWithStringKey("topic0", 0, "key0", "value0", 0, 1000),
                // fails in the output format, as STRING values are not supported by default
                createRecordWithStringValueSchema("topic0", 0, "key1", "value1", 1, 1001),
                createRecordWithStringKey("topic0", 0, "key2", "value2", 2, 1002)));

        assertThatThrownBy(() -> task.flush(null)).isInstanceOf(ConnectException.class);

        // The failed writer is closed as well, so no writer or upload is left behind.
        assertThat(FieldSupport.EXTRACTION.fieldValue("s3ObjectWriters", Map.class, task)).isEmpty();
        assertThat(openUploads.get()).isZero();
        assertThat(testBucketAccessor.readAndDecodeLines("key0", CompressionType.NONE, 0, 1))
                .containsExactly(List.of("key0", "topic0value0"));
        assertThat(testBucketAccessor.readAndDecodeLines("key2", CompressionType.NONE, 0, 1))
                .containsExactly(List.of("key2", "topic0value2"));
    }

    // Returns an S3Client that tracks how many multipart uploads are in progress at the same time.
    private static S3Client uploadCountingS3Client(final AtomicInteger openUploads,
            final AtomicInteger maxOpenUploads) {
        final S3Client spiedClient = Mockito.spy(s3Client); // NOPMD close resource after use this is a spy
        Mockito.lenient().doAnswer(invocation -> {
            maxOpenUploads.accumulateAndGet(openUploads.incrementAndGet(), Math::max);
            return invocation.callRealMethod();
        }).when(spiedClient).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        Mockito.lenient().doAnswer(invocation -> {
            openUploads.decrementAndGet();
            return invocation.callRealMethod();
        }).when(spiedClient).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        return spiedClient;
    }

    private SinkRecord createRecordWithStringKey(final String topic, final int partition, final String key,
            final String name, final int offset, final long timestamp) {
        return new SinkRecord(topic, partition, Schema.STRING_SCHEMA, key, Schema.BYTES_SCHEMA,
                (topic + name).getBytes(StandardCharsets.UTF_8), offset, timestamp, TimestampType.CREATE_TIME);
    }

    private SinkRecord createRecordWithStringValueSchema(final String topic, final int partition, final String key,
            final String value, final int offset, final long timestamp) {
        return new SinkRecord(topic, partition, Schema.STRING_SCHEMA, key, Schema.STRING_SCHEMA, value, offset,
                timestamp, TimestampType.CREATE_TIME);
    }

    private Collection<SinkRecord> createBatchOfRecord(final int offsetFrom, final int offsetTo) {
        final ArrayList<SinkRecord> records = new ArrayList<>();
        for (int offset = offsetFrom; offset < offsetTo; offset++) {
            final ConnectHeaders connectHeaders = createTestHeaders();
            final SinkRecord record = new SinkRecord( // NOPMD AvoidInstantiatingObjectsInLoops
                    "test-topic", 0, Schema.BYTES_SCHEMA, "test-key".getBytes(StandardCharsets.UTF_8),
                    Schema.BYTES_SCHEMA, "test-value".getBytes(StandardCharsets.UTF_8), offset, 1000L,
                    TimestampType.CREATE_TIME, connectHeaders);
            records.add(record);

        }
        return records;
    }

    private SinkRecord createRecordWithStructValueSchema(final String topic, final int partition, final String key,
            final String name, final int offset, final long timestamp) {
        final Schema schema = SchemaBuilder.struct().field("name", Schema.STRING_SCHEMA);
        final Struct struct = new Struct(schema).put("name", name);
        return new SinkRecord(topic, partition, Schema.STRING_SCHEMA, key, schema, struct, offset, timestamp,
                TimestampType.CREATE_TIME);
    }

    private ConnectHeaders createTestHeaders() {
        final ConnectHeaders connectHeaders = new ConnectHeaders();
        connectHeaders.addBytes("test-header-key-1", "test-header-value-1".getBytes(StandardCharsets.UTF_8));
        connectHeaders.addBytes("test-header-key-2", "test-header-value-2".getBytes(StandardCharsets.UTF_8));
        return connectHeaders;
    }

    private SinkRecord createRecord(final String topic, final int partition, final String key, final String name,
            final int offset, final long timestamp) {

        return new SinkRecord(topic, partition, Schema.BYTES_SCHEMA, key.getBytes(StandardCharsets.UTF_8),
                Schema.BYTES_SCHEMA, (topic + name).getBytes(StandardCharsets.UTF_8), offset, timestamp,
                TimestampType.CREATE_TIME);
    }

    private ConnectHeaders readHeaders(final String headerString) {
        final ConnectHeaders connectHeaders = new ConnectHeaders();
        final String[] headers = headerString.split(";");
        for (final String header : headers) {
            final String[] keyValue = header.split(":");
            final String key = new String(Base64.getDecoder().decode(keyValue[0]), StandardCharsets.UTF_8); // NOPMD
                                                                                                            // AvoidInstantiatingObjectsInLoops
            final byte[] value = Base64.getDecoder().decode(keyValue[1]);
            final SchemaAndValue schemaAndValue = byteArrayConverter.toConnectHeader("topic0", key, value);
            connectHeaders.add(key, schemaAndValue);
        }
        return connectHeaders;
    }

    private boolean headersEquals(final Iterable<Header> headers1, final Iterable<Header> headers2) {
        final Iterator<Header> h1Iterator = headers1.iterator();
        final Iterator<Header> h2Iterator = headers2.iterator();
        while (h1Iterator.hasNext() && h2Iterator.hasNext()) {
            final Header header1 = h1Iterator.next();
            final Header header2 = h2Iterator.next();
            if (!Objects.equals(header1.key(), header2.key())) {
                return false;
            }
            if (!Objects.equals(header1.schema().type(), header2.schema().type())) {
                return false;
            }
            if (header1.schema().type() != Schema.Type.BYTES) {
                return false;
            }
            if (header2.schema().type() != Schema.Type.BYTES) {
                return false;
            }
            if (!Arrays.equals((byte[]) header1.value(), (byte[]) header2.value())) {
                return false;
            }
        }
        return !h1Iterator.hasNext() && !h2Iterator.hasNext();
    }

    static class MutableClock extends Clock {
        private Instant clock;
        private final ZoneId zone;

        MutableClock(final Instant start) {
            super();
            this.clock = start;
            this.zone = ZoneId.of("UTC");
        }

        void advance(final Duration duration) {
            this.clock = this.clock.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(final ZoneId zone) {
            return new MutableClock(clock);
        }

        @Override
        public Instant instant() {
            return clock;
        }
    }

}
