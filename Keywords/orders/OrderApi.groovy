package orders

import com.kms.katalon.core.annotation.Keyword
import com.kms.katalon.core.testobject.ResponseObject
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import internal.GlobalVariable

class OrderApi {
    @Keyword
    Map payload() {
        [customerName: "QA-${UUID.randomUUID()}", product: 'Assessment Book', quantity: 2, unitPrice: 12500]
    }

    @Keyword
    ResponseObject create(Object payload) {
        WS.sendRequest(findTestObject('Orders/Create Order', [('baseUrl'): GlobalVariable.baseUrl, ('body'): JsonOutput.toJson(payload)]))
    }

    @Keyword
    ResponseObject get(String id) {
        WS.sendRequest(findTestObject('Orders/Get Order', [('baseUrl'): GlobalVariable.baseUrl, ('orderId'): id]))
    }

    @Keyword
    ResponseObject list() {
        WS.sendRequest(findTestObject('Orders/List Orders', [('baseUrl'): GlobalVariable.baseUrl]))
    }

    static Object json(ResponseObject response) {
        new JsonSlurper().parseText(response.getResponseBodyContent())
    }

    @Keyword
    Map verifyOrder(ResponseObject response, int statusCode, Map payload) {
        WS.verifyResponseStatusCode(response, statusCode)
        def order = json(response)
        assert order instanceof Map : 'Order response must be a JSON object'
        assert order.id instanceof String && UUID.fromString(order.id).toString() == order.id : 'Invalid generated order UUID'
        assert order.customerName instanceof String && order.product instanceof String
        assert order.quantity instanceof Integer && order.unitPrice instanceof Integer
        assert order.total instanceof Number && order.total == payload.quantity * payload.unitPrice
        assert order.status == 'CREATED'
        assert order.createdAt instanceof String
        java.time.OffsetDateTime.parse(order.createdAt)
        payload.each { key, value -> assert order[key] == value : "Order field ${key} differs from request" }
        order
    }
}
