package chimp

import chimp.protocol.{ElicitationResult, RequestId}
import io.circe.Json
import org.slf4j.LoggerFactory
import sttp.capabilities.Streams
import sttp.model.Header
import sttp.model.sse.ServerSentEvent
import sttp.monad.syntax.*
import sttp.monad.{Canceler, MonadAsyncError, MonadError}
import sttp.tapir.*
import sttp.tapir.json.circe.*
import sttp.tapir.server.ServerEndpoint

import java.util.concurrent.ConcurrentHashMap

private val streamableLogger = LoggerFactory.getLogger("chimp.streamable")

/** Abstraction for creating byte streams from SSE events.
  *
  * Implement this trait to provide streaming support for your effect system (ZIO, cats-effect, etc.)
  *
  * @tparam S
  *   The stream capability type (e.g., `ZioStreams`, `Fs2Streams[IO]`)
  */
trait StreamsAsync[S, F[_], T] extends Streams[S]:
  def async(register: (Either[Throwable, Option[T]] => F[Unit]) => F[Unit]): BinaryStream

/** Global store for pending elicitation requests.
  *
  * Uses a thread-safe ConcurrentHashMap to store callbacks that will be invoked when elicitation responses arrive. This is a simple
  * implementation without session management - all elicitations share a single global namespace.
  */
class ElicitationStore[F[_]]:
  private val pendingElicitations = new ConcurrentHashMap[RequestId, Either[Throwable, ElicitationResult] => Unit]()

  /** Register a callback for an elicitation request.
    * @param id
    *   The unique request ID
    */
  def register(id: RequestId)(using mae: MonadAsyncError[F]): F[ElicitationResult] =
    mae.async { callback =>
      pendingElicitations.put(id, callback)
      Canceler { () =>
        pendingElicitations.remove(id)
        callback(Left(new InterruptedException("Elicitation cancelled")))
      }
    }

  /** Complete a pending elicitation with the given result.
    * @param id
    *   The request ID
    * @param result
    *   The elicitation result from the client
    * @return
    *   true if a pending elicitation was found and completed
    */
  def complete(id: RequestId, result: ElicitationResult): Boolean =
    val callback = pendingElicitations.remove(id)
    if callback != null then
      callback(Right(result))
      true
    else false

  /** Cancel a pending elicitation with an error.
    * @param id
    *   The request ID
    * @param error
    *   The error to pass to the callback
    * @return
    *   true if a pending elicitation was found and cancelled
    */
  def cancel(id: RequestId, error: Throwable): Boolean =
    val callback = pendingElicitations.remove(id)
    if callback != null then
      callback(Left(error))
      true
    else false

/** Creates a Tapir endpoint for MCP Streamable HTTP transport.
  *
  * This endpoint handles POST requests and returns a stream of SSE events. Each JSON-RPC response is sent as a separate SSE event with
  * event type "message".
  *
  * @param tools
  *   The list of tools to expose.
  * @param path
  *   The path components at which to expose the MCP server.
  * @param name
  *   The server name for protocol reporting.
  * @param version
  *   The server version for protocol reporting.
  * @param showJsonSchemaMetadata
  *   Whether to include JSON Schema metadata in tool input schemas.
  * @param streams
  *   The streaming support implementation for your effect system.
  */
def streamableMcpEndpoint[F[_], S](streams: StreamsAsync[S, F, ServerSentEvent])(
    tools: List[ServerTool[?, F]],
    path: List[String] = List("mcp"),
    name: String = "Chimp MCP server",
    version: String = "1.0.0",
    showJsonSchemaMetadata: Boolean = true
): ServerEndpoint[S, F] =
  val handler = new McpHandler[F](tools, name, version, showJsonSchemaMetadata)

  val e = infallibleEndpoint.post
    .in(path.foldLeft(emptyInput)((inputSoFar, pathComponent) => inputSoFar / pathComponent))
    .in(extractFromRequest(_.headers))
    .in(jsonBody[Json])
    .out(streamTextBody(streams)(CodecFormat.TextEventStream(), Some(java.nio.charset.StandardCharsets.UTF_8)))

  ServerEndpoint.public(
    e,
    me => { (input: (Seq[Header], Json)) =>
      val (headers, json) = input

      given MonadError[F] = me

      handler
        .handleStreamable(streams)(json, headers)
        .unit
        .map(Right(_))
    }
  )
