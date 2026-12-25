package sage.client.internal

import scala.collection.mutable

import sage.{CommandTracer, SageEvent}
import sage.cluster.Node

final class RecordingEvents(val tracer: Option[CommandTracer] = None, val serverNode: Option[Node] = None) extends Events {
  private val buf                  = mutable.ArrayBuffer.empty[SageEvent]
  def enabled: Boolean             = true
  def emitsEvents: Boolean         = true
  def emit(event: SageEvent): Unit = synchronized(buf += event: Unit)
  def close(): Unit                = ()
  def events: Vector[SageEvent]    = synchronized(buf.toVector)
}
