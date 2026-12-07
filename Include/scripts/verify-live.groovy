// Checks the local services without the Katalon runner.
import orders.KafkaEvents
import orders.CallbackProvider
import orders.OrderApi
import internal.GlobalVariable
import com.kms.katalon.core.configuration.RunConfiguration as RC
import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

RC.setExecutionSetting([(RC.PROJECT_DIR_PROPERTY):new File('.').canonicalPath])
def client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
def request = { String method, String url, String body = null ->
    def builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15))
        .header('Content-Type', 'application/json')
    builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
    client.send(builder.build(), HttpResponse.BodyHandlers.ofString())
}
def parse = { response -> new JsonSlurper().parseText(response.body()) }

def object = findTestObject('Orders/Create Order', [('baseUrl'):GlobalVariable.baseUrl, ('body'):'{"probe":true}'])
assert object.restUrl == "${GlobalVariable.baseUrl}/orders"
assert object.bodyContent.text == '{"probe":true}'
println 'PASS: Native Katalon Object Repository parsing and parameter substitution'

def kafka = new KafkaEvents()
def consumer = kafka.open()
try {
    Map payload = new OrderApi().payload()
    def response = request('POST', "${GlobalVariable.baseUrl}/orders", JsonOutput.toJson(payload))
    assert response.statusCode() == 201 : response.body()
    Map created = parse(response)
    assert UUID.fromString(created.id).toString() == created.id
    payload.each { key, value -> assert created[key] == value }
    assert created.quantity instanceof Integer && created.unitPrice instanceof Integer
    assert created.total == payload.quantity * payload.unitPrice
    assert created.status == 'CREATED'
    java.time.OffsetDateTime.parse(created.createdAt)
    Map event = kafka.awaitOrder(consumer, created)
    def retrieved = request('GET', "${GlobalVariable.baseUrl}/orders/${created.id}")
    assert retrieved.statusCode() == 200
    assert parse(retrieved) == created && event.order == created
    def list = request('GET', "${GlobalVariable.baseUrl}/orders")
    assert list.statusCode() == 200 && parse(list) instanceof List
    assert parse(list).find { it.id == created.id } == created
    println "PASS: Real REST POST -> Kafka Java consumer -> GET/list consistency (${created.id})"

    def invalid = new JsonSlurper().parse(new File('Data Files/invalid-orders.json'))
    invalid.each { test ->
        def rejected = request('POST', "${GlobalVariable.baseUrl}/orders", JsonOutput.toJson(test.payload))
        assert rejected.statusCode() == 400 : test.name
        assert parse(rejected).error instanceof String
    }
    assert request('POST', "${GlobalVariable.baseUrl}/orders", '{broken').statusCode() == 400
    assert request('GET', "${GlobalVariable.baseUrl}/orders/${UUID.randomUUID()}").statusCode() == 404
    println "PASS: ${invalid.size()} invalid payloads, malformed JSON, nonexistent order"
} finally {
    kafka.close(consumer)
}

def provider = new CallbackProvider()
try {
    String url = provider.start()
    Map payload = [eventType:'ASSESSMENT_CALLBACK', correlationId:UUID.randomUUID().toString()]
    def response = request('POST', url, JsonOutput.toJson(payload))
    assert response.statusCode() == 202 && parse(response) == [accepted:true]
    assert provider.awaitCallback() == payload
    assert request('POST', url, '[]').statusCode() == 400
    assert request('GET', url).statusCode() == 405
    println 'PASS: Real Katalon-controlled HTTP provider, callback capture, invalid JSON and method rejection'
} finally {
    provider.close()
    client.close()
}
