package sage.commands

import java.util.concurrent.TimeUnit

import scala.concurrent.duration.FiniteDuration

import sage.protocol.Frame
import sage.protocol.Frames.{bulk, map}

class StreamsSpec extends munit.FunSuite with BothProtocols {

  private def entry(id: String, fields: String*): Frame = Frame.Array(Vector(bulk(id), Frame.Array(fields.toVector.map(bulk))))

  test("XADD decodes the generated id; NOMKSTREAM decodes null as None") {
    assertEquals(Reply.decode(Streams.xAdd("k")(("f", "v")), bulk("1526919030474-55")).toEither, Right(StreamId(1526919030474L, 55L)))
    assertEquals(Reply.decode(Streams.xAddNoMkStream("k")(("f", "v")), Frame.Null).toEither, Right(None))
    assertEquals(Reply.decode(Streams.xAddNoMkStream("k")(("f", "v")), bulk("5-0")).toEither, Right(Some(StreamId(5L, 0L))))
  }

  test("stream ids are unsigned 64-bit numbers when decoded and encoded") {
    val max = StreamId(-1L, -1L)
    assertEquals(Reply.decode(Streams.xAdd("k")(("f", "v")), bulk("18446744073709551615-18446744073709551615")).toEither, Right(max))
    assertEquals(Streams.xDel("k")(max).args(1).asUtf8String, "18446744073709551615-18446744073709551615")
    assertEquals(
      Streams.xRange[String, String, String]("k", StreamRangeId.Exclusive(max)).args(1).asUtf8String,
      "(18446744073709551615-18446744073709551615"
    )
    assertEquals(Streams.xAdd("k", XAddId.AutoSeq(-1L))(("f", "v")).args.map(_.asUtf8String).contains("18446744073709551615-*"), true)
  }

  test("XCFGSET rounds IDMP-DURATION up to whole seconds so ids are kept at least as long as requested") {
    def wire(duration: FiniteDuration) = Streams.xCfgSet("s", idmpDuration = Some(duration)).args(2).asUtf8String
    assertEquals(wire(FiniteDuration(500, TimeUnit.MILLISECONDS)), "1")
    assertEquals(wire(FiniteDuration(1500, TimeUnit.MILLISECONDS)), "2")
    assertEquals(wire(FiniteDuration(3, TimeUnit.SECONDS)), "3")
  }

  test("XRANGE decodes entries, preserving field order") {
    val reply = Frame.Array(Vector(entry("1-0", "a", "1", "b", "2"), entry("2-0", "c", "3")))
    assertEquals(
      Reply.decode(Streams.xRange[String, String, String]("k"), reply).toEither,
      Right(Vector(StreamEntry(StreamId(1L, 0L), Vector("a" -> "1", "b" -> "2")), StreamEntry(StreamId(2L, 0L), Vector("c" -> "3"))))
    )
  }

  test("XREAD decodes a RESP3 map of stream -> entries, and null/timeout as an empty vector") {
    val reply = map("s1" -> Frame.Array(Vector(entry("1-0", "f", "v"))))
    assertEquals(
      Reply.decode(Streams.xRead[String, String, String](("s1", ReadId.New))(), reply).toEither,
      Right(Vector("s1" -> Vector(StreamEntry(StreamId(1L, 0L), Vector("f" -> "v")))))
    )
    assertEquals(Reply.decode(Streams.xRead[String, String, String](("s1", ReadId.New))(), Frame.Null).toEither, Right(Vector.empty))
  }

  test("XREAD also accepts the RESP2 array-of-pairs shape") {
    val reply = Frame.Array(Vector(Frame.Array(Vector(bulk("s1"), Frame.Array(Vector(entry("1-0", "f", "v")))))))
    assertEquals(
      Reply.decode(Streams.xRead[String, String, String](("s1", ReadId.New))(), reply).toEither,
      Right(Vector("s1" -> Vector(StreamEntry(StreamId(1L, 0L), Vector("f" -> "v")))))
    )
  }

  test("XAUTOCLAIM decodes the cursor/entries/deleted triple and the pre-7.0 two-element form") {
    val three = Frame.Array(Vector(bulk("5-0"), Frame.Array(Vector(entry("1-0", "f", "v"))), Frame.Array(Vector(bulk("2-0")))))
    assertEquals(
      Reply.decode(Streams.xAutoClaim[String, String, String]("k", "g", "c", FiniteDuration(1, TimeUnit.SECONDS)), three).toEither,
      Right(XAutoClaimResult(StreamId(5L, 0L), Vector(StreamEntry(StreamId(1L, 0L), Vector("f" -> "v"))), Vector(StreamId(2L, 0L))))
    )
    val two   = Frame.Array(Vector(bulk("0-0"), Frame.Array(Vector(entry("1-0", "f", "v")))))
    assertEquals(
      Reply.decode(Streams.xAutoClaim[String, String, String]("k", "g", "c", FiniteDuration(1, TimeUnit.SECONDS)), two).toEither,
      Right(XAutoClaimResult(StreamId(0L, 0L), Vector(StreamEntry(StreamId(1L, 0L), Vector("f" -> "v"))), Vector.empty))
    )
  }

  test("XAUTOCLAIM tolerates a tombstone entry [id, nil] as an entry with no fields") {
    val reply = Frame.Array(Vector(bulk("0-0"), Frame.Array(Vector(Frame.Array(Vector(bulk("1-0"), Frame.Null)))), Frame.Array(Vector.empty)))
    assertEquals(
      Reply.decode(Streams.xAutoClaim[String, String, String]("k", "g", "c", FiniteDuration(1, TimeUnit.SECONDS)), reply).toEither,
      Right(XAutoClaimResult(StreamId(0L, 0L), Vector(StreamEntry(StreamId(1L, 0L), Vector.empty)), Vector.empty))
    )
  }

  test("XPENDING summary decodes the populated form and the empty group") {
    val populated = Frame.Array(
      Vector(
        Frame.Integer(2L),
        bulk("1-0"),
        bulk("9-0"),
        Frame.Array(Vector(Frame.Array(Vector(bulk("c1"), bulk("1"))), Frame.Array(Vector(bulk("c2"), bulk("1")))))
      )
    )
    assertEquals(
      Reply.decode(Streams.xPending("k", "g"), populated).toEither,
      Right(PendingSummary(2L, Some(StreamId(1L, 0L)), Some(StreamId(9L, 0L)), Vector("c1" -> 1L, "c2" -> 1L)))
    )
    val empty     = Frame.Array(Vector(Frame.Integer(0L), Frame.Null, Frame.Null, Frame.Null))
    assertEquals(Reply.decode(Streams.xPending("k", "g"), empty).toEither, Right(PendingSummary(0L, None, None, Vector.empty)))
  }

  test("XPENDING extended decodes a row with its idle time and delivery count") {
    val reply = Frame.Array(Vector(Frame.Array(Vector(bulk("1-0"), bulk("c1"), Frame.Integer(5000L), Frame.Integer(3L)))))
    assertEquals(
      Reply.decode(Streams.xPendingExtended("k", "g"), reply).toEither,
      Right(Vector(PendingEntry(StreamId(1L, 0L), "c1", FiniteDuration(5000L, TimeUnit.MILLISECONDS), 3L)))
    )
  }

  test("XDELEX decodes the per-id deletion status") {
    val reply = Frame.Array(Vector(Frame.Integer(1L), Frame.Integer(-1L), Frame.Integer(2L)))
    assertEquals(
      Reply.decode(Streams.xDelEx("k")(StreamId(1L, 0L), StreamId(2L, 0L), StreamId(3L, 0L)), reply).toEither,
      Right(Vector(StreamEntryDeletion.Deleted, StreamEntryDeletion.NotFound, StreamEntryDeletion.Retained))
    )
  }

  test("XINFO STREAM decodes leniently: 7.0 fields present, and absent as None") {
    val withNew = map(
      "length"                  -> Frame.Integer(2L),
      "radix-tree-keys"         -> Frame.Integer(1L),
      "radix-tree-nodes"        -> Frame.Integer(2L),
      "last-generated-id"       -> bulk("5-0"),
      "max-deleted-entry-id"    -> bulk("3-0"),
      "entries-added"           -> Frame.Integer(7L),
      "recorded-first-entry-id" -> bulk("1-0"),
      "groups"                  -> Frame.Integer(1L),
      "first-entry"             -> entry("1-0", "f", "v"),
      "last-entry"              -> entry("5-0", "g", "w")
    )
    val info    = Reply.decode(StreamInfo.xInfoStream[String, String, String]("k"), withNew).toEither.toOption.get
    assertEquals(info.length, 2L)
    assertEquals(info.entriesAdded, Some(7L))
    assertEquals(info.maxDeletedEntryId, Some(StreamId(3L, 0L)))
    assertEquals(info.firstEntry, Some(StreamEntry(StreamId(1L, 0L), Vector("f" -> "v"))))

    val legacy = map(
      "length"            -> Frame.Integer(0L),
      "radix-tree-keys"   -> Frame.Integer(0L),
      "radix-tree-nodes"  -> Frame.Integer(1L),
      "last-generated-id" -> bulk("0-0"),
      "groups"            -> Frame.Integer(0L),
      "first-entry"       -> Frame.Null,
      "last-entry"        -> Frame.Null
    )
    val old    = Reply.decode(StreamInfo.xInfoStream[String, String, String]("k"), legacy).toEither.toOption.get
    assertEquals(old.entriesAdded, None)
    assertEquals(old.maxDeletedEntryId, None)
    assertEquals(old.firstEntry, None)
  }

  test("XINFO GROUPS decodes entries-read/lag as optional, tolerating a null lag") {
    val reply = Frame.Array(
      Vector(
        map(
          "name"              -> bulk("g1"),
          "consumers"         -> Frame.Integer(2L),
          "pending"           -> Frame.Integer(3L),
          "last-delivered-id" -> bulk("5-0"),
          "entries-read"      -> Frame.Integer(5L),
          "lag"               -> Frame.Null
        )
      )
    )
    assertEquals(
      Reply.decode(StreamInfo.xInfoGroups("k"), reply).toEither,
      Right(Vector(GroupInfo("g1", 2L, 3L, StreamId(5L, 0L), Some(5L), None)))
    )
  }

  test("XINFO GROUPS and XINFO CONSUMERS decode the RESP2 flat arrays like the RESP3 maps") {
    decodesAlike(
      StreamInfo.xInfoGroups("st"),
      "*1\r\n%6\r\n$4\r\nname\r\n$1\r\ng\r\n$9\r\nconsumers\r\n:1\r\n$7\r\npending\r\n:1\r\n$17\r\nlast-delivered-id\r\n$3\r\n1-1\r\n" +
        "$12\r\nentries-read\r\n:1\r\n$3\r\nlag\r\n:1\r\n",
      Vector(GroupInfo("g", 1L, 1L, StreamId(1L, 1L), Some(1L), Some(1L)))
    )
    decodesAlike(
      StreamInfo.xInfoConsumers("st", "g"),
      "*1\r\n%4\r\n$4\r\nname\r\n$5\r\nalice\r\n$7\r\npending\r\n:1\r\n$4\r\nidle\r\n:5\r\n$8\r\ninactive\r\n:7\r\n",
      Vector(ConsumerInfo("alice", 1L, FiniteDuration(5L, TimeUnit.MILLISECONDS), Some(FiniteDuration(7L, TimeUnit.MILLISECONDS))))
    )
  }

  test("XINFO reports a consumer that never read an entry as having no activity time") {
    val consumer = map(
      "name"     -> bulk("c1"),
      "pending"  -> Frame.Integer(0L),
      "idle"     -> Frame.Integer(5L),
      "inactive" -> Frame.Integer(-1L)
    )
    assertEquals(
      Reply.decode(StreamInfo.xInfoConsumers("k", "g"), Frame.Array(Vector(consumer))).toEither.map(_.map(_.inactive)),
      Right(Vector(None))
    )

    val fullConsumer = map("name" -> bulk("c1"), "active-time" -> Frame.Integer(-1L), "pending" -> Frame.Array(Vector.empty))
    val group        = map("name" -> bulk("g1"), "last-delivered-id" -> bulk("0-0"), "consumers" -> Frame.Array(Vector(fullConsumer)))
    val reply        = map("length" -> Frame.Integer(0L), "last-generated-id" -> bulk("0-0"), "groups" -> Frame.Array(Vector(group)))
    assertEquals(
      Reply.decode(StreamInfo.xInfoStreamFull[String, String, String]("k"), reply).toEither.map(_.groups.flatMap(_.consumers.map(_.activeTime))),
      Right(Vector(None))
    )
  }

  test("XINFO STREAM FULL decodes the 4-element group PEL row and the 3-element consumer PEL row") {
    val groupPel    = Frame.Array(Vector(Frame.Array(Vector(bulk("1-0"), bulk("c1"), Frame.Integer(1000L), Frame.Integer(2L)))))
    val consumerPel = Frame.Array(Vector(Frame.Array(Vector(bulk("1-0"), Frame.Integer(1000L), Frame.Integer(2L)))))
    val consumer    = map("name" -> bulk("c1"), "pel-count" -> Frame.Integer(1L), "pending" -> consumerPel)
    val group       = map(
      "name"              -> bulk("g1"),
      "last-delivered-id" -> bulk("1-0"),
      "pel-count"         -> Frame.Integer(1L),
      "pending"           -> groupPel,
      "consumers"         -> Frame.Array(Vector(consumer))
    )
    val reply       = map(
      "length"            -> Frame.Integer(1L),
      "radix-tree-keys"   -> Frame.Integer(1L),
      "radix-tree-nodes"  -> Frame.Integer(2L),
      "last-generated-id" -> bulk("1-0"),
      "entries"           -> Frame.Array(Vector(entry("1-0", "f", "v"))),
      "groups"            -> Frame.Array(Vector(group))
    )
    val full        = Reply.decode(StreamInfo.xInfoStreamFull[String, String, String]("k"), reply).toEither.toOption.get
    assertEquals(full.entries.map(_.id), Vector(StreamId(1L, 0L)))
    val g           = full.groups.head
    assertEquals(g.pending, Vector(FullPendingEntry(StreamId(1L, 0L), Some("c1"), java.time.Instant.ofEpochMilli(1000L), 2L)))
    assertEquals(g.consumers.head.pending, Vector(FullPendingEntry(StreamId(1L, 0L), None, java.time.Instant.ofEpochMilli(1000L), 2L)))
  }
}
