import orders.OrderApi
import orders.KafkaEvents
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS

def api = new OrderApi()

import groovy.json.JsonOutput
import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import internal.GlobalVariable

def fixture = new File(com.kms.katalon.core.configuration.RunConfiguration.getProjectDir(), 'Data Files/invalid-orders.json')
def cases = new groovy.json.JsonSlurper().parse(fixture)
cases.each { test ->
    def response = api.create(test.payload)
    WS.verifyResponseStatusCode(response, 400)
    assert OrderApi.json(response).error instanceof String : test.name
}
def invalidJson = WS.sendRequest(findTestObject('Orders/Create Order', [('baseUrl'): GlobalVariable.baseUrl, ('body'): '{broken']))
WS.verifyResponseStatusCode(invalidJson, 400)
def missing = api.get(UUID.randomUUID().toString())
WS.verifyResponseStatusCode(missing, 404)
assert OrderApi.json(missing).error == 'Order not found'
