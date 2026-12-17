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

import java.util.Arrays;
import java.util.Collection;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;

public enum S3ObservabilityOutputType {
    LOG("log"), CLOUD_WATCH("cloud_watch");

    private final String name;

    S3ObservabilityOutputType(final String name) {
        this.name = name;
    }

    public static S3ObservabilityOutputType forName(final String name) {
        Objects.requireNonNull(name, "name cannot be null");
        for (final S3ObservabilityOutputType outputType : S3ObservabilityOutputType.values()) {
            if (outputType.name.equalsIgnoreCase(name)) {
                return outputType;
            }
        }
        throw new IllegalArgumentException("Unknown S3 Observability Output Type: " + name);
    }

    public static boolean isValidName(final String name) {
        return names().contains(name.toLowerCase(Locale.getDefault()));
    }

    public static Collection<String> names() {
        return Arrays.stream(values()).map(v -> v.name).collect(Collectors.toList());
    }

    public String getName() {
        return name;
    }
}
