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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

public class S3OutputStream extends OutputStream {

    private final Logger logger = LoggerFactory.getLogger(S3OutputStream.class);

    public static final int DEFAULT_PART_SIZE = 5 * 1024 * 1024;

    private final S3Client client;

    private final ByteBuffer byteBuffer;

    private final String bucketName;

    private final String key;

    private MultipartUpload multipartUpload;

    private final int partSize;

    private final String serverSideEncryptionAlgorithm;

    private boolean closed;

    @SuppressFBWarnings(value = "EI_EXPOSE_REP2", justification = "AmazonS3 client is mutable")
    public S3OutputStream(final String bucketName, final String key, final int partSize, final S3Client client) {
        this(bucketName, key, partSize, client, null);
    }

    @SuppressFBWarnings(value = "EI_EXPOSE_REP2", justification = "AmazonS3 client is mutable")
    public S3OutputStream(final String bucketName, final String key, final int partSize, final S3Client client,
            final String serverSideEncryptionAlgorithm) {
        super();
        this.bucketName = bucketName;
        this.key = key;
        this.client = client;
        this.partSize = partSize;
        this.byteBuffer = ByteBuffer.allocate(partSize);
        this.serverSideEncryptionAlgorithm = serverSideEncryptionAlgorithm;
    }

    @Override
    public void write(final int singleByte) throws IOException {
        write(new byte[] { (byte) singleByte }, 0, 1);
    }

    @Override
    public void write(final byte[] bytes, final int off, final int len) throws IOException {
        if (closed) {
            // a write after close() would start a new multipart upload that is never completed
            throw new IOException("Stream is closed for s3://" + bucketName + "/" + key);
        }
        if (Objects.isNull(bytes) || bytes.length == 0) {
            return;
        }
        if (Objects.isNull(multipartUpload)) {
            multipartUpload = newMultipartUpload();
        }
        final var source = ByteBuffer.wrap(bytes, off, len);
        while (source.hasRemaining()) {
            final var transferred = Math.min(byteBuffer.remaining(), source.remaining());
            final var offset = source.arrayOffset() + source.position();
            byteBuffer.put(source.array(), offset, transferred);
            source.position(source.position() + transferred);
            if (!byteBuffer.hasRemaining()) {
                flushBuffer(0, partSize, partSize);
            }
        }
    }

    private MultipartUpload newMultipartUpload() throws IOException {
        logger.debug("Create new multipart upload request");

        final var initialRequest = client.createMultipartUpload(CreateMultipartUploadRequest.builder()
                .bucket(bucketName)
                .serverSideEncryption(this.serverSideEncryptionAlgorithm)
                .key(key)
                .build());
        logger.debug("Upload ID: {}", initialRequest.uploadId());
        return new MultipartUpload(initialRequest.uploadId());
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        if (byteBuffer.position() > 0 && Objects.nonNull(multipartUpload)) {
            flushBuffer(byteBuffer.arrayOffset(), byteBuffer.position(), byteBuffer.position());
        }
        if (Objects.nonNull(multipartUpload)) {
            multipartUpload.complete();
            logger.debug("Completed and closed upload of multipart {}", multipartUpload.uploadId);
            multipartUpload = null; // NOPMD NullAssignment

        }
        closed = true;
        super.close();
    }

    /**
     * Discards everything written so far: the multipart upload, if one was started, is aborted instead of completed, so
     * no object is created. The stream is closed afterwards.
     */
    public void abort() {
        if (closed) {
            return;
        }
        closed = true;
        if (Objects.nonNull(multipartUpload)) {
            multipartUpload.abort();
            multipartUpload = null; // NOPMD NullAssignment
        }
    }

    private void flushBuffer(final int offset, final int length, final int partSize) throws IOException {
        try {
            multipartUpload.uploadPart(new ByteArrayInputStream(byteBuffer.array(), offset, length), partSize);
            byteBuffer.clear();
        } catch (final Exception e) { // NOPMD AvoidCatchingGenericException
            multipartUpload.abort();
            multipartUpload = null; // NOPMD NullAssignment
            logger.debug("Multipartupload failed with exception {}", e.getMessage());
            throw new IOException(e);
        }
    }

    private class MultipartUpload {

        private final String uploadId;

        private final List<CompletedPart> completedParts = new ArrayList<>();

        public MultipartUpload(final String uploadId) {
            this.uploadId = uploadId;
        }

        public void uploadPart(final InputStream inputStream, final int partSize) throws IOException {
            final var partNumber = completedParts.size() + 1;
            final var uploadPartRequest = UploadPartRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .uploadId(uploadId)
                    .partNumber(partNumber)
                    .build();
            final UploadPartResponse uploadResult = client.uploadPart(uploadPartRequest,
                    RequestBody.fromByteBuffer(ByteBuffer.wrap(inputStream.readAllBytes())));
            final CompletedPart part = CompletedPart.builder().partNumber(partNumber).eTag(uploadResult.eTag()).build();
            completedParts.add(part);
        }

        public void complete() {
            // splitting builder and request makes stubbing simpler.
            final var completeMultiPartUploadRequest = CompleteMultipartUploadRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .uploadId(uploadId)
                    .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build())
                    .build();

            client.completeMultipartUpload(completeMultiPartUploadRequest);
        }

        public void abort() {
            // splitting builder and request makes stubbing simpler.
            final var abort = AbortMultipartUploadRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .uploadId(uploadId)
                    .build();
            logger.debug("Abort uploadId: {}", uploadId);
            client.abortMultipartUpload(abort);
        }

    }

}
