import orders.CallbackProvider
import orders.OrderApi
import groovy.json.JsonOutput
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject

def provider = new CallbackProvider()
try {
    String url = provider.start()
    Map payload = [eventType: 'ASSESSMENT_CALLBACK', correlationId: UUID.randomUUID().toString()]
    def response = WS.sendRequest(findTestObject('Orders/Callback', [('callbackUrl'): url, ('body'): JsonOutput.toJson(payload)]))
    WS.verifyResponseStatusCode(response, 202)
    assert OrderApi.json(response) == [accepted: true]
    assert provider.awaitCallback() == payload
} finally {
    provider.close()
}
