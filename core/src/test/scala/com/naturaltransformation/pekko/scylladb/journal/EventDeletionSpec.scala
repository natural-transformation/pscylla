/*
 * Copyright 2026 Natural Transformation BV
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.naturaltransformation.pekko.scylladb.journal

import scala.concurrent.{ExecutionContext, Future}

import com.typesafe.config.ConfigFactory

import com.naturaltransformation.pekko.scylladb.TestSettings
import com.naturaltransformation.pekko.scylladb.session.{FakeStatement, ScyllaSession}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.{EventFilter, TestKit}

import org.scalacheck.{Gen, Shrink}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/** Deletes events, and finds the highest sequence number afterwards. */
class EventDeletionSpec
    extends TestKit(
      ActorSystem(
        "EventDeletionSpec",
        ConfigFactory
          .parseString("pekko.loggers = [\"org.apache.pekko.testkit.TestEventListener\"]")
          .withFallback(ConfigFactory.load())
      )
    )
    with AnyWordSpecLike
    with Matchers
    with ScalaCheckPropertyChecks
    with BeforeAndAfterAll {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 500)

  // Smaller values are not always valid ones, so don't look for them after a failure.
  private implicit def noShrink[T]: Shrink[T] = Shrink.shrinkAny

  // Everything runs on the thread of the test, so every future is completed as soon as we have it.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  override protected def afterAll(): Unit = shutdown(system)

  /** A journal with these events, and what works on it. */
  private class Journal(sizes: Seq[Int], partitionSize: Int, overrides: String = "") {
    private val plugin     = TestSettings(s"journal { target-partition-size = $partitionSize, $overrides }")
    private val statements = new JournalStatements(plugin)
    val tables             = new FakeJournalTables(statements, FakeJournalTables.partitionsOf(sizes, partitionSize))
    private val session    = new ScyllaSession(() => Future.successful(tables.driver.session))
    val highest: Long      = tables.messages.size

    val sequenceNrs = new SequenceNrs(session, statements, plugin.journalSettings, readProfile = "my-profile")
    val deletion    = new EventDeletion(session, statements, plugin.journalSettings, sequenceNrs, system.log)

    def isRowDelete(statement: FakeStatement): Boolean = statement.cql == statements.deleteMessages
    def rowDeletes: List[FakeStatement]                = tables.driver.statements.filter(isRowDelete)
  }

  /** The sizes of the writes, and the partition size. */
  private val journals: Gen[(List[Int], Int)] = for {
    partitionSize <- Gen.choose(1, 6)
    count         <- Gen.choose(0, 12)
    sizes         <- Gen.listOfN(count, Gen.choose(1, 2 * partitionSize))
  } yield (sizes, partitionSize)

  /** A part of all events. The extremes are more interesting than the rest. */
  private val fractions: Gen[Double] = Gen.oneOf(Gen.const(0.0), Gen.const(1.0), Gen.choose(0.0, 1.0))

  private def succeeded(result: Future[?]): Unit = {
    result.value.foreach(_.failed.foreach(e => fail(e)))
    result.isCompleted shouldBe true
  }

  private def failureOf(result: Future[?]): Throwable = result.failed.value.get.get

  "Deleting events" must {

    "remove all events up to a sequence number, and no others" in {
      forAll(journals, fractions, fractions) { case ((sizes, partitionSize), first, second) =>
        val journal = new Journal(sizes, partitionSize)
        import journal._
        List(first, second).map(fraction => (highest * fraction).toLong).sorted.foreach { last =>
          succeeded(deletion.deleteTo("p", last))
          tables.messages.keySet shouldBe (last + 1 to highest).toSet
          sequenceNrs.deletedTo("p").value.get.get shouldBe last
          // Nothing of this may change where a persistent actor continues.
          sequenceNrs.highest("p", from = 0).value.get.get shouldBe highest
        }
      }
    }

    "remove everything with Long.MaxValue, without forgetting the highest sequence number" in {
      forAll(journals) { case (sizes, partitionSize) =>
        val journal = new Journal(sizes, partitionSize)
        import journal._
        succeeded(deletion.deleteTo("p", Long.MaxValue))
        tables.messages shouldBe Map.empty
        sequenceNrs.highest("p", from = 0).value.get.get shouldBe highest
      }
    }

    "not mark more events as deleted than there are, when that is not known" in {
      // The cleanup tool does this. A new event would never be read if it were marked as deleted.
      val journal = new Journal(List(1, 1, 1), partitionSize = 2)
      succeeded(journal.deletion.deleteExisting("p", toSequenceNr = 100))
      journal.tables.deletedTo shouldBe Some(3)
      journal.tables.messages shouldBe Map.empty
    }

    "not look at partitions that have been emptied before" in {
      val journal = new Journal(List.fill(12)(1), partitionSize = 2)
      succeeded(journal.deletion.deleteTo("p", 8))
      val before = journal.rowDeletes.size
      succeeded(journal.deletion.deleteTo("p", 10))
      // the partition of 9 and 10, and the next one
      journal.rowDeletes.drop(before).map(_.values(1)) shouldBe List(4L, 5L)
    }

    "never lower the number that is marked as deleted" in {
      val journal = new Journal(List(1, 1, 1), partitionSize = 10)
      succeeded(journal.deletion.deleteTo("p", 2))
      succeeded(journal.deletion.deleteTo("p", 1))
      journal.tables.deletedTo shouldBe Some(2)
    }

    "hide events before it removes them, because readers may be active" in {
      val journal = new Journal(List(1, 1, 1), partitionSize = 10)
      journal.tables.failing = {
        case statement if journal.isRowDelete(statement) => new RuntimeException("write timeout")
      }
      EventFilter
        .warning(start = "Unable to complete deletes for persistence id p, toSequenceNr 2", occurrences = 1)
        .intercept {
          failureOf(journal.deletion.deleteTo("p", 2)).getMessage shouldBe "write timeout"
        }
      journal.tables.deletedTo shouldBe Some(2)
      journal.tables.messages.keySet shouldBe Set(1L, 2L, 3L)
    }

    "not remove events when they can't be hidden" in {
      val journal = new Journal(List(1, 1, 1), partitionSize = 10)
      journal.tables.failing = {
        case FakeStatement(cql, _, _) if cql.startsWith("INSERT") => new RuntimeException("write timeout")
      }
      failureOf(journal.deletion.deleteTo("p", 2)).getMessage shouldBe "write timeout"
      journal.tables.messages should have size 3
    }

    "remove the events when it is tried again after a failure" in {
      val journal = new Journal(List.fill(9)(1), partitionSize = 2)
      journal.tables.failing = {
        case statement if journal.isRowDelete(statement) => new RuntimeException("write timeout")
      }
      failureOf(journal.deletion.deleteTo("p", 7))
      journal.tables.failing = PartialFunction.empty
      succeeded(journal.deletion.deleteTo("p", 7))
      journal.tables.messages.keySet shouldBe Set(8L, 9L)
    }

    "be refused when it is switched off" in {
      val journal = new Journal(List(1, 1, 1), partitionSize = 10, "support-deletes = off")
      List(1L, Long.MaxValue).foreach { to =>
        failureOf(journal.deletion.deleteTo("p", to)).getMessage should include("support-deletes=off")
      }
      failureOf(journal.deletion.deleteExisting("p", 1)).getMessage should include("support-deletes=off")
      journal.tables.driver.requests shouldBe Nil
      // Then there is also no need to look for deleted events when a persistent actor starts.
      journal.sequenceNrs.highest("p", from = 0).value.get.get shouldBe 3
      journal.tables.driver.statements.filter(_.cql.contains("metadata")) shouldBe Nil
    }
  }

  "The highest sequence number" must {

    "be found from any snapshot, also when events after it have been deleted" in {
      forAll(journals, fractions, fractions) { case ((sizes, partitionSize), snapshot, deleted) =>
        val journal = new Journal(sizes, partitionSize)
        import journal._
        succeeded(deletion.deleteTo("p", (highest * deleted).toLong))
        sequenceNrs.highest("p", from = (highest * snapshot).toLong).value.get.get shouldBe highest
      }
    }

    "be that of the snapshot when all events before it are gone" in {
      val journal = new Journal(Nil, partitionSize = 10)
      journal.sequenceNrs.highest("p", from = 25).value.get.get shouldBe 25
    }

    "be read with the given profile" in {
      val journal = new Journal(List(1, 1, 1), partitionSize = 10)
      journal.sequenceNrs.highest("p", from = 0)
      journal.tables.driver.requests.flatMap(_.profile).distinct shouldBe List("my-profile")
    }

    "be unknown when a read fails, because a guess would overwrite events" in {
      val journal = new Journal(List(1, 1, 1), partitionSize = 1)
      List("sequence_nr", "deleted_to").foreach { column =>
        journal.tables.failing = {
          case FakeStatement(cql, _, _) if cql.startsWith(s"SELECT $column") => new RuntimeException("read timeout")
        }
        failureOf(journal.sequenceNrs.highest("p", from = 0)).getMessage shouldBe "read timeout"
      }
    }
  }
}
