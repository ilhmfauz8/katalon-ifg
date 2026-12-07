package orders

import com.kms.katalon.core.annotation.Keyword
import groovy.json.JsonSlurper
import internal.GlobalVariable
import java.time.Duration
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.ConsumerRecord

class KafkaEvents {
    @Keyword
    KafkaConsumer open() {
        long timeout = (GlobalVariable.kafkaTimeoutSeconds as long) * 1000L
        assert timeout >= 1000 && timeout <= 300000 : 'Kafka timeout must be 1 to 300 seconds'
        def consumer = new KafkaConsumer<String, String>([
            'bootstrap.servers': GlobalVariable.kafkaBootstrapServers.toString(),
            'group.id': 'katalon-' + UUID.randomUUID().toString(),
            'key.deserializer': 'org.apache.kafka.common.serialization.StringDeserializer',
            'value.deserializer': 'org.apache.kafka.common.serialization.StringDeserializer',
            'enable.auto.commit': 'false', 'auto.offset.reset': 'latest',
            'default.api.timeout.ms': timeout.toString(), 'request.timeout.ms': '10000'
        ])
        try {
            consumer.subscribe([GlobalVariable.kafkaTopic.toString()])
            long deadline = System.nanoTime() + Duration.ofMillis(timeout).toNanos()
            while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250))
            }
            assert !consumer.assignment().isEmpty() : 'Kafka consumer not assigned before timeout'
            // Set the starting offsets before POST so the new event is not skipped.
            consumer.assignment().each { consumer.position(it, Duration.ofMillis(timeout)) }
            consumer
        } catch (Throwable failure) {
            consumer.close(Duration.ofSeconds(5))
            throw failure
        }
    }

    @Keyword
    Map awaitOrder(KafkaConsumer consumer, Map order) {
        long deadline = System.nanoTime() + Duration.ofSeconds(GlobalVariable.kafkaTimeoutSeconds as long).toNanos()
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(250))) {
                def event = new JsonSlurper().parseText(record.value())
                if (!(event instanceof Map) || event.orderId != order.id) continue
                assert record.topic() == GlobalVariable.kafkaTopic
                assert record.key() == order.id
                assert event.orderId instanceof String
                assert event.eventType instanceof String && event.eventType == 'ORDER_CREATED'
                assert event.order instanceof Map
                assert event.order.quantity instanceof Integer && event.order.unitPrice instanceof Integer
                assert event.order == order : 'Kafka payload differs from REST order'
                return event
            }
        }
        throw new AssertionError("No event for order ${order.id} within ${GlobalVariable.kafkaTimeoutSeconds}s")
    }

    @Keyword
    void close(KafkaConsumer consumer) {
        consumer?.close(Duration.ofSeconds(5))
    }
}
