package io.kestra.plugin.gcp.pubsub;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.google.cloud.pubsub.v1.AckReplyConsumer;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;

import io.kestra.plugin.gcp.pubsub.model.SerdeType;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class ConsumeReceiverTest {
    @Test
    void nacksMessagesPastMaxRecords() {
        var output = new ByteArrayOutputStream();
        var total = new AtomicInteger();
        var latch = new CountDownLatch(1);
        var threadException = new AtomicReference<Exception>();
        MessageReceiver receiver = Consume.builder().build()
            .receiver(output, SerdeType.STRING, 1, null, ZonedDateTime.now(), total, latch, threadException);

        var first = mock(AckReplyConsumer.class);
        receiver.receiveMessage(message("1"), first);
        int sizeAfterFirst = output.size();

        // already pulled by the subscriber before it stopped
        var second = mock(AckReplyConsumer.class);
        var third = mock(AckReplyConsumer.class);
        receiver.receiveMessage(message("2"), second);
        receiver.receiveMessage(message("3"), third);

        verify(first).ack();
        verify(second).nack();
        verify(second, never()).ack();
        verify(third).nack();
        verify(third, never()).ack();
        assertThat(total.get(), is(1));
        assertThat(output.size(), is(sizeAfterFirst));
        assertThat(latch.getCount(), is(0L));
    }

    @Test
    void zeroMaxRecordsNacksAndEndsTheConsume() {
        var output = new ByteArrayOutputStream();
        var total = new AtomicInteger();
        var latch = new CountDownLatch(1);
        MessageReceiver receiver = Consume.builder().build()
            .receiver(output, SerdeType.STRING, 0, null, ZonedDateTime.now(), total, latch, new AtomicReference<>());

        var consumer = mock(AckReplyConsumer.class);
        receiver.receiveMessage(message("1"), consumer);

        verify(consumer).nack();
        verify(consumer, never()).ack();
        assertThat(total.get(), is(0));
        assertThat(output.size(), is(0));
        assertThat(latch.getCount(), is(0L));
    }

    @Test
    void writesAndAcksEveryMessageWithoutMaxRecords() {
        var output = new ByteArrayOutputStream();
        var total = new AtomicInteger();
        var latch = new CountDownLatch(1);
        MessageReceiver receiver = Consume.builder().build()
            .receiver(output, SerdeType.STRING, null, Duration.ofMinutes(1), ZonedDateTime.now(), total, latch, new AtomicReference<>());

        var consumer = mock(AckReplyConsumer.class);
        receiver.receiveMessage(message("1"), consumer);
        receiver.receiveMessage(message("2"), consumer);

        verify(consumer, times(2)).ack();
        assertThat(total.get(), is(2));
        assertThat(latch.getCount(), is(1L));
    }

    @Test
    void failedWriteIsNackedAndNotCounted() {
        OutputStream failing = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("disk full");
            }
        };
        var total = new AtomicInteger();
        var latch = new CountDownLatch(1);
        var threadException = new AtomicReference<Exception>();
        MessageReceiver receiver = Consume.builder().build()
            .receiver(failing, SerdeType.STRING, 1, null, ZonedDateTime.now(), total, latch, threadException);

        var consumer = mock(AckReplyConsumer.class);
        receiver.receiveMessage(message("1"), consumer);

        verify(consumer).nack();
        verify(consumer, never()).ack();
        assertThat(total.get(), is(0));
        assertThat(threadException.get(), instanceOf(IOException.class));
        assertThat(latch.getCount(), is(0L));
    }

    private static PubsubMessage message(String data) {
        return PubsubMessage.newBuilder()
            .setData(ByteString.copyFromUtf8(data))
            .setMessageId(data)
            .build();
    }
}
