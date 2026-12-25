package sage.client.internal

import sage.protocol.Frame

final class DyingTransport(onFrame: Frame => Unit, onClosed: () => Unit) extends Transport {
  def start(): Unit                    = ()
  def send(item: Transport.Item): Unit = {
    item.writeAttempted()
    Replies.withSetup(_ => Nil)(item.payload).foreach(onFrame)
    if (item.payload.asUtf8String.contains("LIB-VER")) onClosed()
  }
  def close(): Unit                    = ()
}
