/*
 * Copyright 2026 Aiven Oy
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

package io.aiven.kafka.connect.config.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import io.aiven.kafka.connect.tools.AwsCredentialBaseConfig;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ServiceClientConfiguration;

final class S3ClientFactoryTest {

    private S3ClientFactory factory;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        factory = new S3ClientFactory();
        props = new HashMap<>();
        props.put(S3ConfigFragment.AWS_S3_BUCKET_NAME_CONFIG, "any-bucket");
        props.put(S3ConfigFragment.AWS_ACCESS_KEY_ID_CONFIG, "access-key");
        props.put(S3ConfigFragment.AWS_SECRET_ACCESS_KEY_CONFIG, "secret-key");
    }

    @Test
    void createsClientWithoutEndpointOverride() {
        props.put(S3ConfigFragment.AWS_S3_REGION_CONFIG, Region.EU_WEST_1.id());
        final S3ConfigFragment config = new S3ConfigFragment(new AwsCredentialBaseConfig(props));

        try (S3Client client = factory.createAmazonS3Client(config)) {
            final S3ServiceClientConfiguration clientConfig = client.serviceClientConfiguration();
            assertThat(clientConfig.region()).isEqualTo(Region.EU_WEST_1);
            assertThat(clientConfig.endpointOverride()).isEmpty();
            assertThat(clientConfig.overrideConfiguration().metricPublishers()).isEmpty();
        }
    }

    @Test
    void createsClientWithEndpointOverride() {
        final String endpoint = "http://localhost:9000";
        props.put(S3ConfigFragment.AWS_S3_ENDPOINT_CONFIG, endpoint);
        props.put(S3ConfigFragment.AWS_S3_REGION_CONFIG, Region.US_EAST_1.id());
        final S3ConfigFragment config = new S3ConfigFragment(new AwsCredentialBaseConfig(props));

        try (S3Client client = factory.createAmazonS3Client(config)) {
            final S3ServiceClientConfiguration clientConfig = client.serviceClientConfiguration();
            assertThat(clientConfig.region()).isEqualTo(Region.US_EAST_1);
            assertThat(clientConfig.endpointOverride()).contains(URI.create(endpoint));
        }
    }

    @Test
    void createsClientWithMetricPublisherWhenEndpointSet() {
        props.put(S3ConfigFragment.AWS_S3_ENDPOINT_CONFIG, "http://localhost:9000");
        props.put(S3ConfigFragment.AWS_S3_METRIC_PUBLISHING_ENABLED, "true");
        props.put(S3ConfigFragment.AWS_S3_METRIC_PUBLISHING_TYPE, S3ObservabilityOutputType.LOG.getName());
        final S3ConfigFragment config = new S3ConfigFragment(new AwsCredentialBaseConfig(props));

        try (S3Client client = factory.createAmazonS3Client(config)) {
            assertThat(client.serviceClientConfiguration().overrideConfiguration().metricPublishers()).hasSize(1)
                    .first()
                    .isInstanceOf(LoggingMetricsPublisher.class);
        }
    }
}
