package chimp

import _root_.zio.*
import chimp.zio.ZioStreamsAsync
import io.circe.*
import io.circe.parser.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.monad.MonadError
import sttp.tapir.ztapir.RIOMonadError

class StreamingSpec extends AnyFlatSpec with Matchers:

  given MonadError[Task] = new RIOMonadError[Any]

  "StreamableMcpHandler" should "return SSE stream for initialize request" in:
    import sttp.tapir.Schema

    case class TestInput(value: String) derives Schema, Codec

    val testTool = tool("test")
      .description("Test tool")
      .input[TestInput]
      .serverLogic[Task] { (input, _) =>
        ZIO.right(s"Got: ${input.value}")
      }

    val handler = new McpHandler[Task](
      List(testTool),
      "Test Server",
      "1.0.0",
      true
    )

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

    val runtime = Runtime.default
    val byteStream = handler.handleStreamable(ZioStreamsAsync)(initRequest, Seq.empty)

    // Collect the byte stream and convert to string
    val bytes = Unsafe.unsafe { implicit unsafe =>
      runtime.unsafe.run(byteStream.runCollect).getOrThrow()
    }
    val responseStr = new String(bytes.toArray, java.nio.charset.StandardCharsets.UTF_8)

    // Parse the SSE response
    responseStr should include("event: message")
    responseStr should include("data:")

    // Extract JSON from SSE data line
    val dataLine = responseStr.split("\n").find(_.startsWith("data:")).get
    val jsonStr = dataLine.stripPrefix("data:").trim
    val json = parse(jsonStr).getOrElse(fail("Invalid JSON"))
    json.hcursor.downField("result").downField("protocolVersion").as[String] shouldBe Right("2025-06-18")
