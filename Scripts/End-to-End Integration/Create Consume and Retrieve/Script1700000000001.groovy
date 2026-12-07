import orders.OrderApi
import orders.KafkaEvents
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS

def api = new OrderApi()

def kafka = new KafkaEvents()
def consumer = kafka.open()
try {
    Map payload = api.payload()
    Map created = api.verifyOrder(api.create(payload), 201, payload)
    Map event = kafka.awaitOrder(consumer, created)
    Map retrieved = api.verifyOrder(api.get(created.id), 200, payload)
    assert retrieved == created
    assert retrieved == event.order
} finally {
    kafka.close(consumer)
}
