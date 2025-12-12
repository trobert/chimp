package chimp

import _root_.zio.*
import _root_.zio.stream.ZStream
import chimp.protocol.{ElicitationAction, ElicitationProperty, ElicitationSchema}
import chimp.zio.{RIOMonadAsyncError, ZioStreamsAsync}
import io.circe.*
import io.circe.parser.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.monad.MonadAsyncError

class StreamingSpec extends AnyFlatSpec with Matchers:

  given MonadAsyncError[Task] = new RIOMonadAsyncError[Any]

  val runtime = Runtime.default

  def runStream(byteStream: ZStream[Any, Throwable, Byte]): String =
    val bytes = Unsafe.unsafe { implicit unsafe =>
      runtime.unsafe.run(byteStream.runCollect).getOrThrow()
    }
    new String(bytes.toArray, java.nio.charset.StandardCharsets.UTF_8)

  def extractJsonFromSse(responseStr: String): Json =
    val dataLine = responseStr.split("\n").find(_.startsWith("data:")).get
    val jsonStr = dataLine.stripPrefix("data:").trim
    parse(jsonStr).getOrElse(fail(s"Invalid JSON: $jsonStr"))

  def extractAllJsonFromSse(responseStr: String): List[Json] =
    responseStr
      .split("\n")
      .filter(_.startsWith("data:"))
      .map(_.stripPrefix("data:").trim)
      .map(s => parse(s).getOrElse(fail(s"Invalid JSON: $s")))
      .toList

  import sttp.tapir.Schema
  case class TestInput(value: String) derives Schema, Codec
  case class EmptyInput() derives Schema, Codec

  def createHandler(tools: List[ServerTool[?, Task]]): McpHandler[Task] =
    new McpHandler[Task](tools, "Test Server", "1.0.0", showJsonSchemaMetadata = false)

  "StreamableMcpHandler" should "return SSE stream for initialize request" in:
    val testTool = tool("test")
      .description("Test tool")
      .input[TestInput]
      .serverLogic[Task] { (input, _) =>
        ZIO.right(s"Got: ${input.value}")
      }

    val handler = createHandler(List(testTool))

    val initRequest = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("initialize"),
      "id" -> Json.fromString("init-1"),
      "params" -> Json.obj(
        "protocolVersion" -> Json.fromString("2025-06-18"),
        "capabilities" -> Json.obj(),
        "clientInfo" -> Json.obj(
          "name" -> Json.fromString("test"),
          "version" -> Json.fromString("1.0")
        )
      )
    )

    val byteStream = handler.handleStreamable(ZioStreamsAsync)(initRequest, Seq.empty)
    val responseStr = runStream(byteStream)

    // Parse the SSE response
    responseStr should include("event: message")
    responseStr should include("data:")

    val json = extractJsonFromSse(responseStr)
    json.hcursor.downField("result").downField("protocolVersion").as[String] shouldBe Right("2025-06-18")

  it should "return tools list" in:
    val testTool = tool("my-tool")
      .description("A test tool")
      .input[TestInput]
      .serverLogic[Task] { (input, _) =>
        ZIO.right(s"Got: ${input.value}")
      }

    val handler = createHandler(List(testTool))

    val listRequest = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("tools/list"),
      "id" -> Json.fromString("list-1")
    )

    val byteStream = handler.handleStreamable(ZioStreamsAsync)(listRequest, Seq.empty)
    val responseStr = runStream(byteStream)
    val json = extractJsonFromSse(responseStr)

    val tools = json.hcursor.downField("result").downField("tools").as[List[Json]]
    tools.isRight shouldBe true
    tools.toOption.get.size shouldBe 1
    tools.toOption.get.head.hcursor.downField("name").as[String] shouldBe Right("my-tool")

  it should "call a tool and return result" in:
    val testTool = tool("echo")
      .description("Echoes the input")
      .input[TestInput]
      .serverLogic[Task] { (input, _) =>
        ZIO.right(s"Echo: ${input.value}")
      }

    val handler = createHandler(List(testTool))

    val callRequest = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("tools/call"),
      "id" -> Json.fromString("call-1"),
      "params" -> Json.obj(
        "name" -> Json.fromString("echo"),
        "arguments" -> Json.obj(
          "value" -> Json.fromString("hello world")
        )
      )
    )

    val byteStream = handler.handleStreamable(ZioStreamsAsync)(callRequest, Seq.empty)
    val responseStr = runStream(byteStream)
    val json = extractJsonFromSse(responseStr)

    val content = json.hcursor.downField("result").downField("content").downArray.downField("text").as[String]
    content shouldBe Right("Echo: hello world")

  it should "return error for unknown tool" in:
    val handler = createHandler(List.empty)

    val callRequest = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("tools/call"),
      "id" -> Json.fromString("call-1"),
      "params" -> Json.obj(
        "name" -> Json.fromString("nonexistent"),
        "arguments" -> Json.obj()
      )
    )

    val byteStream = handler.handleStreamable(ZioStreamsAsync)(callRequest, Seq.empty)
    val responseStr = runStream(byteStream)
    val json = extractJsonFromSse(responseStr)

    val errorMessage = json.hcursor.downField("error").downField("message").as[String]
    errorMessage.toOption.get should include("Unknown tool")

  it should "send elicitation request and wait for response" in:
    val elicitingTool = tool("greet")
      .description("Greets with elicitation")
      .input[EmptyInput]
      .streamingServerLogic[Task] { (_, _, exchange) =>
        val schema = ElicitationSchema(
          properties = Map(
            "name" -> ElicitationProperty(`type` = "string", description = Some("Your name"))
          ),
          required = Some(List("name"))
        )
        exchange.createElicitation("What is your name?", schema).map { result =>
          result.action match
            case ElicitationAction.accept =>
              val name = result.content.flatMap(_.hcursor.downField("name").as[String].toOption).getOrElse("unknown")
              Right(s"Hello, $name!")
            case _ => Left("Cancelled")
        }
      }

    val handler = createHandler(List(elicitingTool))

    // Start the tool call - this will send an elicitation request and wait
    val callRequest = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("tools/call"),
      "id" -> Json.fromString("call-1"),
      "params" -> Json.obj(
        "name" -> Json.fromString("greet"),
        "arguments" -> Json.obj()
      )
    )

    // Run the stream in a fiber so we can send the elicitation response
    val byteStream = handler.handleStreamable(ZioStreamsAsync)(callRequest, Seq.empty)

    val testEffect = for
      // Start collecting the stream in a fiber
      streamFiber <- byteStream.runCollect.fork
      // Give it time to send the elicitation request
      _ <- ZIO.sleep(100.millis)
      // Send the elicitation response
      elicitationResponse = Json.obj(
        "jsonrpc" -> Json.fromString("2.0"),
        "id" -> Json.fromString("elicit-1"),
        "result" -> Json.obj(
          "action" -> Json.fromString("accept"),
          "content" -> Json.obj("name" -> Json.fromString("Alice"))
        )
      )
      responseStream = handler.handleStreamable(ZioStreamsAsync)(elicitationResponse, Seq.empty)
      _ <- responseStream.runDrain
      // Wait for the original stream to complete
      bytes <- streamFiber.join
    yield new String(bytes.toArray, java.nio.charset.StandardCharsets.UTF_8)

    val responseStr = Unsafe.unsafe { implicit unsafe =>
      runtime.unsafe.run(testEffect).getOrThrow()
    }

    val jsonMessages = extractAllJsonFromSse(responseStr)
    jsonMessages.size shouldBe 2

    // First message should be the elicitation request
    val elicitRequest = jsonMessages.head
    elicitRequest.hcursor.downField("method").as[String] shouldBe Right("elicitation/create")

    // Second message should be the tool result
    val toolResult = jsonMessages(1)
    val content = toolResult.hcursor.downField("result").downField("content").downArray.downField("text").as[String]
    content shouldBe Right("Hello, Alice!")

  it should "handle elicitation error from client" in:
    val elicitingTool = tool("greet")
      .description("Greets with elicitation")
      .input[EmptyInput]
      .streamingServerLogic[Task] { (_, _, exchange) =>
        val schema = ElicitationSchema(
          properties = Map("name" -> ElicitationProperty(`type` = "string")),
          required = Some(List("name"))
        )
        exchange
          .createElicitation("What is your name?", schema)
          .fold(
            error => Left(s"Elicitation failed: ${error.getMessage}"),
            result => Right(s"Got: ${result.action}")
          )
      }

    val handler = createHandler(List(elicitingTool))

    val callRequest = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("tools/call"),
      "id" -> Json.fromString("call-1"),
      "params" -> Json.obj(
        "name" -> Json.fromString("greet"),
        "arguments" -> Json.obj()
      )
    )

    val byteStream = handler.handleStreamable(ZioStreamsAsync)(callRequest, Seq.empty)

    val testEffect = for
      streamFiber <- byteStream.runCollect.fork
      _ <- ZIO.sleep(100.millis)
      // Send an error response (client doesn't support elicitation)
      errorResponse = Json.obj(
        "jsonrpc" -> Json.fromString("2.0"),
        "id" -> Json.fromString("elicit-1"),
        "error" -> Json.obj(
          "code" -> Json.fromInt(-32601),
          "message" -> Json.fromString("Method not found")
        )
      )
      responseStream = handler.handleStreamable(ZioStreamsAsync)(errorResponse, Seq.empty)
      _ <- responseStream.runDrain
      bytes <- streamFiber.join
    yield new String(bytes.toArray, java.nio.charset.StandardCharsets.UTF_8)

    val responseStr = Unsafe.unsafe { implicit unsafe =>
      runtime.unsafe.run(testEffect).getOrThrow()
    }

    val jsonMessages = extractAllJsonFromSse(responseStr)
    jsonMessages.size shouldBe 2

    // Second message should be the tool result with error
    val toolResult = jsonMessages(1)
    val content = toolResult.hcursor.downField("result").downField("content").downArray.downField("text").as[String]
    content.toOption.get should include("Elicitation failed")

  it should "handle notification (no response)" in:
    val handler = createHandler(List.empty)

    val notification = Json.obj(
      "jsonrpc" -> Json.fromString("2.0"),
      "method" -> Json.fromString("notifications/initialized")
    )

    val byteStream = handler.handleStreamable(ZioStreamsAsync)(notification, Seq.empty)
    val responseStr = runStream(byteStream)

    // Notifications should return empty stream
    responseStr shouldBe empty
