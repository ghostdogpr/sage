package sage.client.internal

import java.util.concurrent.atomic.{AtomicReference, AtomicReferenceArray}
import java.util.concurrent.locks.ReentrantLock

import scala.annotation.tailrec
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import sage.SageException
import sage.SageException.{ConnectionLost, NotConnected, TimedOut}
import sage.client.DedicatedPoolConfig
import sage.commands.{Command, Connection}
import sage.protocol.Frame

/**
  * A pool of dedicated connections for blocking commands, transactions, and lock replication checks. Connections are created when needed,
  * used by one caller, and returned to the pool while healthy. A lost connection is discarded. When no idle connection is available, the
  * pool opens a new one.
  *
  * A request made while the client is disconnected fails immediately with `NotConnected`. When all connections are busy, acquisition
  * waits up to `acquireTimeout`, shortened by a lock write's deadline, and then fails with `TimedOut`. Closing the pool also closes connections
  * in use, causing their commands to fail with `ConnectionLost(true)`.
  */
final private[client] class DedicatedPool(
  factory: MultiplexedConnection.TransportFactory,
  bootstrap: Bootstrap,
  scheduler: Scheduler,
  isLive: () => Boolean,
  config: DedicatedPoolConfig,
  connectTimeoutMillis: Long
) {

  private val lock      = new ReentrantLock()
  private val available = lock.newCondition()

  private val idle                              = mutable.ArrayDeque.empty[DedicatedPool.Idle]
  private val live                              = mutable.Set.empty[DedicatedConnection]
  // connections whose socket is being opened outside the lock, so close() can abort one still connecting
  private val establishing                      = mutable.Set.empty[DedicatedConnection]
  private var closing                           = false
  private val sweepHandle: Scheduler.Cancelable =
    config.idleTimeout match {
      case interval: FiniteDuration => scheduler.every(interval)(sweepExpired())
      case _                        => null
    }

  /**
    * Runs a blocking command on a borrowed connection and releases it after the reply or failure. Acquisition runs on another thread
    * because it may wait for a pool slot or open a socket. After an `ASK` redirect, `asking` writes `ASKING` and the command consecutively on
    * the same leased connection. The `ASKING` reply is discarded, and the command's reply releases the connection.
    */
  def use[A](command: Command[A], callback: Try[A] => Unit, lease: DedicatedPool.Lease = new DedicatedPool.Lease, asking: Boolean = false): Unit =
    useConnection(callback, lease, asking)(_.submit(command, _))

  // WAIT blocks its socket. Keep the write and confirmation on one leased connection so other commands can proceed independently.
  def useLockWrite[A](
    command: Command[A],
    asking: Boolean,
    callback: Try[A] => Unit,
    lease: DedicatedPool.Lease,
    replication: LockReplication
  ): Unit =
    useConnection(callback, lease, asking, Some(replication.deadlineMillis))(replication.submit(_, command, _))

  private def useConnection[A](
    callback: Try[A] => Unit,
    lease: DedicatedPool.Lease,
    asking: Boolean,
    deadlineMillis: Option[Long] = None
  )(submit: (DedicatedConnection, Try[A] => Unit) => Unit): Unit =
    if (!isLive()) callback(Failure(NotConnected()))
    else if (!lease.beginAcquire(this)) callback(Failure(ConnectionLost(mayHaveExecuted = true)))
    else
      scheduler.after(Duration.Zero) {
        val acquired =
          try Right(acquire(Some(lease), deadlineMillis))
          catch {
            case e: SageException => Left(e)
            case NonFatal(_)      => Left(ConnectionLost(mayHaveExecuted = false))
          }
        acquired match {
          case Left(error) =>
            lease.endAcquire()
            callback(Failure(error))
          case Right(conn) =>
            // Cancellation can precede attachment while acquisition waits for a socket or pool slot.
            val onInterrupt = () => callback(Failure(ConnectionLost(mayHaveExecuted = true)))
            if (lease.attach(this, conn, onInterrupt)) {
              // the leased connection is exclusive, so ASKING stays adjacent to the command
              if (asking) conn.submit[Unit](Connection.asking, _ => ())
              submit(
                conn,
                result =>
                  if (lease.finish(conn)) {
                    release(conn)
                    callback(result)
                  }
              )
            } else onInterrupt()
        }
      }

  /**
    * Borrows a connection for the full duration of a transaction. This method can wait for a pool slot or open a socket, so callers must
    * run it on a blocking thread. It fails with `NotConnected` when the client is not live.
    */
  def acquireForTransaction(): DedicatedConnection = {
    if (!isLive()) throw NotConnected()
    acquire()
  }

  /**
    * Returns a leased connection. `reusable` recycles it to the idle set; otherwise (a transaction left with watches armed, or interrupted
    * mid-command) it is discarded outright rather than handed to the next borrower with residual `WATCH`/`MULTI` state.
    */
  def releaseTransaction(connection: DedicatedConnection, reusable: Boolean): Unit =
    if (reusable) release(connection)
    else
      locked {
        discardLocked(connection)
        available.signal()
      }

  private[internal] def wakeWaiters(): Unit = locked(available.signalAll())

  // a connection admitted before the loss may point to the previous server after a failover, so it is discarded when released
  private[internal] def onLivenessLost(): Unit =
    locked {
      live.foreach(_.markDead())
      available.signalAll()
    }

  def close(): Unit = {
    val toClose = locked {
      closing = true
      if (sweepHandle != null) sweepHandle.cancel()
      available.signalAll()
      val snapshot = (live ++ establishing).toVector
      live.clear()
      idle.clear()
      snapshot
    }
    toClose.foreach(_.close())
  }

  private def acquire(lease: Option[DedicatedPool.Lease] = None, deadlineMillis: Option[Long] = None): DedicatedConnection = {
    val budgetNanos                          = deadlineMillis.fold(config.acquireTimeout.toNanos) { deadline =>
      math.min(config.acquireTimeout.toNanos, (deadline - scheduler.nowMillis).millis.toNanos)
    }
    // Condition waits use real nanoseconds, so only the remaining duration crosses from the scheduler's monotonic clock.
    val deadlineNanos                        = System.nanoTime() + budgetNanos
    @tailrec def loop(): DedicatedConnection = {
      if (lease.exists(_.isCancelled)) throw ConnectionLost(mayHaveExecuted = true)
      if (closing) throw NotConnected()
      // reject acquisition while the shared connection is reconnecting; repeat the liveness check after each wake-up
      if (!isLive()) throw NotConnected()
      val remaining = deadlineNanos - System.nanoTime()
      // A lock deadline limits the write itself. An expired write must not take a slot even when one is immediately available.
      if (deadlineMillis.isDefined && remaining <= 0L) {
        available.signal()
        throw acquireTimedOut(budgetNanos.nanos)
      }
      val reused    = takeIdleLocked()
      if (reused != null) reused
      else if (live.size + establishing.size < config.maxConnections) establishOutsideLock()
      else if (remaining <= 0L) throw acquireTimedOut(budgetNanos.nanos)
      else {
        available.awaitNanos(remaining): Unit
        loop()
      }
    }
    locked(loop())
  }

  // Entered holding the lock; registers the connection, drops the lock for the blocking establish, then re-accounts under it.
  private def establishOutsideLock(): DedicatedConnection = {
    val connection = new DedicatedConnection(factory, scheduler)
    establishing += connection
    lock.unlock()
    onThrow(connection.handshake(bootstrap, connectTimeoutMillis)) { _ =>
      locked {
        establishing -= connection
        available.signal()
      }
      lock.lock() // re-take so acquire()'s `locked` block unlocks exactly once on exit
    }
    lock.lock()
    establishing -= connection
    if (closing || !isLive()) {
      available.signal()
      scheduleClose(connection)
      throw NotConnected()
    }
    live += connection
    connection
  }

  private def acquireTimedOut(budget: FiniteDuration): TimedOut =
    TimedOut(s"dedicated pool acquire timed out after ${math.max(0L, budget.toMillis)}ms")

  private def takeIdleLocked(): DedicatedConnection = {
    var result: DedicatedConnection = null
    while (result == null && idle.nonEmpty) {
      val candidate = idle.removeLast()
      if (reusable(candidate)) result = candidate.connection
      else discardLocked(candidate.connection)
    }
    result
  }

  private def release(connection: DedicatedConnection): Unit =
    locked {
      if (closing || !healthy(connection)) discardLocked(connection)
      else idle.append(DedicatedPool.Idle(connection, scheduler.nowMillis))
      available.signal()
    }

  private def sweepExpired(): Unit = {
    val toClose = locked {
      val due     = Vector.newBuilder[DedicatedConnection]
      idle.filterInPlace { entry =>
        val keep = reusable(entry)
        if (!keep) due += entry.connection
        keep
      }
      val expired = due.result()
      expired.foreach(live -= _)
      expired
    }
    toClose.foreach(scheduleClose) // never close on the timer thread: close() joins I/O threads
  }

  private def healthy(connection: DedicatedConnection): Boolean = !connection.isDead && isLive()

  private def reusable(entry: DedicatedPool.Idle): Boolean = healthy(entry.connection) && !expired(entry)

  private def expired(entry: DedicatedPool.Idle): Boolean =
    config.idleTimeout.isFinite && scheduler.nowMillis - entry.idleSinceMillis >= config.idleTimeout.toMillis

  // must hold the lock; callers that free an occupied slot signal waiters themselves
  private def discardLocked(connection: DedicatedConnection): Unit = {
    live -= connection
    scheduleClose(connection)
  }

  // closing joins the connection's I/O threads. Schedule it outside the pool lock and timer thread.
  private def scheduleClose(connection: DedicatedConnection): Unit =
    scheduler.after(Duration.Zero)(connection.close())

  private inline def locked[A](inline body: A): A = {
    lock.lock()
    try body
    finally lock.unlock()
  }
}

/**
  * A connection borrowed exclusively from the [[DedicatedPool]]. It does not reconnect or run a watchdog. If the connection is lost, the
  * pool discards it and in-flight work fails with `ConnectionLost(mayHaveExecuted = true)`. Replies are matched in order. This allows the
  * synchronous connection setup to finish before the connection is borrowed and keeps a transaction's `MULTI`, queued-command, and `EXEC`
  * replies aligned with their commands.
  */
final private[client] class DedicatedConnection(factory: MultiplexedConnection.TransportFactory, scheduler: Scheduler)
  extends Pipe(factory, scheduler) {

  // The pool discards a dead connection on release, and closing here would fail the rest of a MULTI/EXEC batch the server discards anyway.
  override protected def onReadOnly(): Unit = ()

  /**
    * Sends `MULTI`, `commands` and `EXEC` as a single pipelined write and returns their raw reply frames. The caller decodes the `EXEC`
    * array per position against the original commands.
    */
  def submitExec(commands: Vector[Command[?]], callback: Try[TxSupport.ExecReplies] => Unit): Unit = {
    val queued                     = (Connection.multi +: commands).map(_.rawFrame)
    val replies                    = new AtomicReferenceArray[Try[Frame]](queued.length)
    // replies arrive in write order, so EXEC's reply comes after every queued reply is stored
    val onExec: Try[Frame] => Unit = {
      case Failure(lost: ConnectionLost) => callback(Failure(lost))
      case exec                          => callback(Success(TxSupport.ExecReplies(Vector.tabulate(queued.length)(replies.get), exec)))
    }
    reserve(queued.length + 1)
    val entries                    = Vector.tabulate(queued.length)(i => new Entry[Frame](queued(i), replies.set(i, _)))
    sendAll(entries :+ new Entry(Connection.exec.rawFrame, onExec))
  }
}

private[client] object DedicatedPool {

  final case class Idle(connection: DedicatedConnection, idleSinceMillis: Long)

  /**
    * Tracks the connection held by one operation, including after redirects. `attach` records a leased connection and its interruption
    * callback. `finish` clears the lease after a reply. `cancel` discards the current connection and invokes the callback, which completes
    * tracing and events for the interrupted command. Cancellation wakes pool waiters. A connection acquired after cancellation is returned
    * to the pool because it has received no command from this operation.
    */
  final class Lease {
    private val state = new AtomicReference[AnyRef]() // null idle, Waiting during acquisition, Held while leased, Cancelled terminal

    private[internal] def beginAcquire(pool: DedicatedPool): Boolean = state.compareAndSet(null, Waiting(pool))

    private[internal] def endAcquire(): Unit = state.get() match {
      case w: Waiting => state.compareAndSet(w, null): Unit
      case _          => ()
    }

    private[internal] def isCancelled: Boolean = state.get() == Cancelled

    private[internal] def attach(pool: DedicatedPool, conn: DedicatedConnection, onInterrupt: () => Unit): Boolean = {
      val attached = state.get() match {
        case w: Waiting => state.compareAndSet(w, Held(pool, conn, onInterrupt))
        case _          => false
      }
      if (!attached) pool.releaseTransaction(conn, reusable = true)
      attached
    }

    private[internal] def finish(conn: DedicatedConnection): Boolean =
      state.get() match {
        case h: Held if h.conn eq conn => state.compareAndSet(h, null)
        case _                         => false
      }

    def cancel(): Unit = state.getAndSet(Cancelled) match {
      case w: Waiting => w.pool.wakeWaiters()
      case h: Held    =>
        h.pool.releaseTransaction(h.conn, reusable = false)
        h.onInterrupt()
      case _          => ()
    }
  }

  final private case class Waiting(pool: DedicatedPool)
  final private case class Held(pool: DedicatedPool, conn: DedicatedConnection, onInterrupt: () => Unit)
  private case object Cancelled
}
