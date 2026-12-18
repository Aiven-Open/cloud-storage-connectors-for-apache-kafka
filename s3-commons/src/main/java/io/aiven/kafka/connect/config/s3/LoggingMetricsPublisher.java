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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.metrics.MetricCollection;
import software.amazon.awssdk.metrics.MetricPublisher;

public class LoggingMetricsPublisher implements MetricPublisher {

    private static final Logger LOG = LoggerFactory.getLogger("LoggingMetricsPublisher");

    /**
     * Notify the publisher of new metric data. After this call returns, the caller can safely discard the given
     * {@code metricCollection} instance if it no longer needs it. Implementations are strongly encouraged to complete
     * any further aggregation and publishing of metrics in an asynchronous manner to avoid blocking the calling thread.
     * <p>
     * With the exception of a {@code null} {@code metricCollection}, all invocations of this method must return
     * normally. This is to ensure that callers of the publisher can safely assume that even in situations where an
     * error happens during publishing that it will not interrupt the calling thread.
     *
     * @param metricCollection
     *            The collection of metrics.
     * @throws IllegalArgumentException
     *             If {@code metricCollection} is {@code null}.
     */
    @Override
    public void publish(final MetricCollection metricCollection) {
        LOG.info("LoggingMetricsPublisher : {}", metricCollection);
    }

    /**
     * {@inheritDoc}
     * <p>
     * <b>Important:</b> Implementations must block the calling thread until all pending metrics are published and any
     * resources acquired have been freed.
     */
    @Override
    public void close() {

    }
}
