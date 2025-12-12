package chimp.zio

import _root_.zio.*
import _root_.zio.stream.ZStream
import chimp.*
import sttp.capabilities.zio.ZioStreams
import sttp.model.sse.ServerSentEvent
import sttp.tapir.ztapir.ZioServerSentEvents

/** ZIO-specific streaming support for MCP Streamable HTTP.
  *
  * This provides a `StreamingSupport` implementation for ZIO streams, allowing the streamable MCP endpoint to work with ZIO HTTP server.
  */
object ZioStreamsAsync extends ZioStreams with StreamsAsync[ZioStreams, Task, ServerSentEvent]:

  override def async(register: (Either[Throwable, Option[ServerSentEvent]] => Task[Unit]) => Task[Unit]): BinaryStream =
    ZioServerSentEvents.serialiseSSEToBytes {
      ZStream.asyncZIO { cb =>
        register {
          case Left(err)        => ZIO.succeed(cb.fail(err))
          case Right(None)      => ZIO.succeed(cb.end)
          case Right(Some(sse)) => ZIO.succeed(cb.single(sse))
        }.catchAll(e => ZIO.succeed(cb.fail(e))).fork
      }
    }
