package chimp

import chimp.protocol.{ElicitationResult, ElicitationSchema, ProgressToken}
import io.circe.{Decoder, Json}
import sttp.model.Header
import sttp.monad.MonadAsyncError
import sttp.shared.Identity
import sttp.tapir.Schema

case class ToolAnnotations(
    title: Option[String] = None,
    readOnlyHint: Option[Boolean] = None,
    destructiveHint: Option[Boolean] = None,
    idempotentHint: Option[Boolean] = None,
    openWorldHint: Option[Boolean] = None
)

/** Describes a tool before the input is specified. */
case class PartialTool(
    name: String,
    description: Option[String] = None,
    annotations: Option[ToolAnnotations] = None
):
  def description(desc: String): PartialTool = copy(description = Some(desc))
  def withAnnotations(ann: ToolAnnotations): PartialTool = copy(annotations = Some(ann))

  /** Specify the input type for the tool, providing both a Tapir Schema and a Circe Decoder. */
  def input[I: Schema: Decoder]: Tool[I] = Tool[I](name, description, summon[Schema[I]], summon[Decoder[I]], annotations)

/** Creates a new MCP tool description with the given name. */
def tool(name: String): PartialTool = PartialTool(name)

//

/** Describes a tool after the input is specified. */
case class Tool[I](
    name: String,
    description: Option[String],
    inputSchema: Schema[I],
    inputDecoder: Decoder[I],
    annotations: Option[ToolAnnotations]
):
  /** Combine the tool description with the server logic, that should be executed when the tool is invoked. The logic, given the input,
    * should return either a tool execution error (`Left`), or a successful textual result (`Right`), using the F-effect.
    */
  def serverLogic[F[_]](logic: (I, Seq[Header]) => F[Either[String, String]]): ServerTool[I, F] =
    ServerTool(name, description, inputSchema, inputDecoder, annotations, (i, t, _) => logic(i, t))

  /** Combine the tool description with the server logic, that should be executed when the tool is invoked. The logic, given the input,
    * should return either a tool execution error (`Left`), or a successful textual result (`Right`).
    *
    * Same as [[serverLogic]], but using the identity "effect".
    */
  def handleWithHeaders(logic: (I, Seq[Header]) => Either[String, String]): ServerTool[I, Identity] =
    ServerTool(name, description, inputSchema, inputDecoder, annotations, (i, t, _) => logic(i, t))

  /** Combine the tool description with the server logic, that should be executed when the tool is invoked. The logic, given the input,
    * should return either a tool execution error (`Left`), or a successful textual result (`Right`).
    *
    * Same as [[handleWithHeaders]], but using no headers.
    */
  def handle(logic: I => Either[String, String]): ServerTool[I, Identity] =
    handleWithHeaders((i, _) => logic(i))

  def streamingServerLogic[F[_]](logic: (I, Seq[Header], Exchange[F]) => F[Either[String, String]]): ServerTool[I, F] =
    ServerTool(name, description, inputSchema, inputDecoder, annotations, logic)

/** A tool that can be executed by the MCP server. */
case class ServerTool[I, F[_]](
    name: String,
    description: Option[String],
    inputSchema: Schema[I],
    inputDecoder: Decoder[I],
    annotations: Option[ToolAnnotations],
    logic: (I, Seq[Header], Exchange[F]) => F[Either[String, String]]
)

trait Exchange[F[_]]:
  /** Send a progress notification to the client.
    *
    * @param progressToken
    *   Token associated with the original request
    * @param progress
    *   Current progress amount (increases as work proceeds)
    * @param total
    *   Optional total items to process or progress needed
    * @param message
    *   Optional description of current progress status
    */
  def sendProgress(progressToken: ProgressToken, progress: Double, total: Option[Double] = None, message: Option[String] = None): F[Unit]

  /** Send a logging message notification to the client.
    *
    * @param level
    *   Severity level per RFC-5424: debug, info, notice, warning, error, critical, alert, emergency
    * @param data
    *   JSON-serializable log content (string, object, etc.)
    * @param logger
    *   Optional name identifying the logging source
    */
  def sendLog(level: String, data: Json, logger: Option[String] = None): F[Unit]

  /** Request user input via elicitation.
    *
    * Sends an `elicitation/create` request to the client and waits for the response. The client will display a form based on the schema and
    * return the user's response.
    *
    * @param message
    *   Descriptive prompt for the user
    * @param schema
    *   JSON Schema defining the expected response structure
    * @return
    *   The user's response (accept with content, decline, or cancel)
    */
  def createElicitation(message: String, schema: ElicitationSchema)(using MonadAsyncError[F]): F[ElicitationResult]
