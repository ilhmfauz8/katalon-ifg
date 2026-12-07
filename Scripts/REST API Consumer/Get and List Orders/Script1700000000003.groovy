import orders.OrderApi
import orders.KafkaEvents
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS

def api = new OrderApi()

Map payload = api.payload()
Map created = api.verifyOrder(api.create(payload), 201, payload)
Map retrieved = api.verifyOrder(api.get(created.id), 200, payload)
assert retrieved == created
def response = api.list()
WS.verifyResponseStatusCode(response, 200)
def orders = OrderApi.json(response)
assert orders instanceof List
assert orders.find { it.id == created.id } == created
