package chimp

//> using dep com.softwaremill.chimp::core:0.1.2
//> using dep com.softwaremill.sttp.tapir::tapir-zio-http-server:1.11.33
//> using dep ch.qos.logback::logback-classic:1.5.18

import _root_.zio.*
import _root_.zio.http.Server
import chimp.protocol.{ElicitationAction, ElicitationProperty, ElicitationSchema}
import chimp.zio.{RIOMonadAsyncError, ZioStreamsAsync}
import io.circe.Codec
import sttp.monad.MonadAsyncError
import sttp.tapir.*
import sttp.tapir.server.ziohttp.ZioHttpInterpreter

/** Example demonstrating elicitation - server-initiated user input requests.
  *
  * This example shows how to create tools that request user input via elicitation.
  * The greet tool asks for the user's name before generating a greeting.
  *
  * To test:
  * {{{
  * # Initialize
  * curl -X POST http://localhost:8080/mcp \
  *   -H "Content-Type: application/json" \
  *   -H "Accept: text/event-stream" \
  *   -d '{"jsonrpc":"2.0","method":"initialize","id":"1","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}'
  *
  * # Call greet tool (with elicitation) - this will wait for a response
  * # Keep this terminal open, the connection will wait for the elicitation response
  * curl -N -X POST http://localhost:8080/mcp \
  *   -H "Content-Type: application/json" \
  *   -H "Accept: text/event-stream" \
  *   -d '{"jsonrpc":"2.0","method":"tools/call","id":"2","params":{"name":"greet","arguments":{}}}'
  *
  * # In another terminal, send the elicitation response to complete the greet tool
  * # (Use the elicitation ID from the first response, e.g., "elicit-1")
  * curl -X POST http://localhost:8080/mcp \
  *   -H "Content-Type: application/json" \
  *   -d '{"jsonrpc":"2.0","id":"elicit-1","result":{"action":"accept","content":{"name":"Alice"}}}'
  * }}}
  */

case class GreetInput() derives Codec, Schema

object ElicitationMain extends ZIOAppDefault:
  /** MonadAsyncError instance for ZIO Task. */
  given MonadAsyncError[Task] = new RIOMonadAsyncError[Any]

  val greetTool = tool("greet")
    .description("Greets the user by name (demonstrates elicitation)")
    .input[GreetInput]

  val greetServerTool = greetTool.streamingServerLogic[Task]: (_, _, exchange) =>
    // Define schema for elicitation - ask for user's name
    val schema = ElicitationSchema(
      properties = Map(
        "name" -> ElicitationProperty(
          `type` = "string",
          description = Some("What is your name?"),
          minLength = Some(1),
          maxLength = Some(100)
        )
      ),
      required = Some(List("name"))
    )

    // Request user input via elicitation
    exchange
      .createElicitation("Please provide your name:", schema)
      .fold(
        failure => Left(s"Elicitation failed: ${failure.getMessage}"),
        result =>
          result.action match
            case ElicitationAction.accept =>
              val name = result.content
                .flatMap(_.hcursor.downField("name").as[String].toOption)
                .getOrElse("stranger")
              Right(s"Hello, $name! Nice to meet you.")
            case ElicitationAction.decline =>
              Right("You declined to provide your name. Hello, mysterious stranger!")
            case ElicitationAction.cancel =>
              Left("Greeting cancelled by user.")
      )

  // Use the elicitation-enabled endpoint
  val mcpServerEndpoint = streamableMcpEndpoint(ZioStreamsAsync)(
    tools = List(greetServerTool),
    path = List("mcp"),
    name = "Elicitation MCP Server",
    version = "1.0.0"
  )

  val routes = ZioHttpInterpreter().toHttp(mcpServerEndpoint)

  override def run =
    ZIO.logInfo("Starting Elicitation MCP Server on http://localhost:8080/mcp") *>
      ZIO.logInfo("This server demonstrates elicitation - server-initiated user input requests") *>
      ZIO.logInfo("Try calling the 'greet' tool and responding to the elicitation request") *>
      Server.serve(routes).provide(Server.default)
