package chimp

//> using dep com.softwaremill.chimp::core:0.1.2
//> using dep com.softwaremill.sttp.tapir::tapir-zio-http-server:1.11.33
//> using dep ch.qos.logback::logback-classic:1.5.18

import _root_.zio.*
import _root_.zio.http.Server
import chimp.zio.ZioStreamsAsync
import io.circe.Codec
import sttp.tapir.*
import sttp.tapir.server.ziohttp.ZioHttpInterpreter

/** Example demonstrating the Streamable HTTP transport.
  *
  * This example exposes an MCP server using the Streamable HTTP transport, where responses are returned as SSE (Server-Sent Events)
  * streams. This allows for streaming responses and progress notifications.
  *
  * To test:
  * {{{
  * curl -X POST http://localhost:8080/mcp \
  *   -H "Content-Type: application/json" \
  *   -H "Accept: text/event-stream" \
  *   -d '{"jsonrpc":"2.0","method":"initialize","id":"1","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}'
  * }}}
  */

case class StreamableInput(a: Int, b: Int) derives Codec, Schema

object StreamableAdderMain extends ZIOAppDefault:
  val adderTool = tool("adder")
    .description("Adds two numbers")
    .withAnnotations(ToolAnnotations(idempotentHint = Some(true)))
    .input[StreamableInput]

  val adderServerTool = adderTool.serverLogic[[X] =>> RIO[Any, X]]: (input, _) =>
    ZIO.succeed(Right(s"The result is ${input.a + input.b}"))

  // Use the ZIO streamable endpoint which returns SSE streams
  val mcpServerEndpoint = streamableMcpEndpoint(ZioStreamsAsync)(
    tools = List(adderServerTool),
    path = List("mcp"),
    name = "Streamable Adder MCP Server",
    version = "1.0.0"
  )

  val routes = ZioHttpInterpreter().toHttp(mcpServerEndpoint)

  override def run =
    ZIO.logInfo("Starting Streamable MCP Server on http://localhost:8080/mcp") *>
      ZIO.logInfo("This server uses Streamable HTTP transport (SSE responses)") *>
      Server.serve(routes).provide(Server.default)
