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

import java.util.concurrent.ConcurrentLinkedQueue

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, BatchType}

import com.naturaltransformation.pekko.scylladb.journal.Partitions.partitionNr
import com.naturaltransformation.pekko.scylladb.session.{FakeCqlSession, FakeRequest, ScyllaSession}
import com.naturaltransformation.pekko.scylladb.{FakeDb, TestSettings}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.testkit.TestKit

import org.scalacheck.{Gen, Shrink}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class EventWriterSpec
    extends TestKit(ActorSystem("EventWriterSpec"))
    with AnyWordSpecLike
    with Matchers
    with ScalaCheckPropertyChecks
    with BeforeAndAfterAll {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 500)

  // Smaller values are not always valid ones, so don't look for them after a failure.
  private implicit def noShrink[T]: Shrink[T] = Shrink.shrinkAny

  // Everything runs on the thread of the test. So all requests have been sent when `write` returns.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  override protected def afterAll(): Unit = shutdown(system)

  private def writer(driver: FakeCqlSession, overrides: String = ""): EventWriter = {
    val plugin  = TestSettings(overrides)
    val session = new ScyllaSession(() => Future.successful(driver.session))
    new EventWriter(session, new JournalStatements(plugin), plugin.journalSettings)
  }

  private def isRegistration(request: FakeRequest): Boolean =
    request.statements.exists(_.cql.contains("INTO pekko.all_persistence_ids"))

  /** The requests that write events. */
  private def eventRequests(driver: FakeCqlSession): List[FakeRequest] = driver.requests.filterNot(isRegistration)

  private def column[T](request: FakeRequest, name: String): List[T] =
    request.statements.map(_.columns(name).asInstanceOf[T])

  private def await[T](future: Future[T]): T = Await.result(future, 10.seconds)

  "The journal" must {

    "write events in order, in batches that fit in two partitions and that never split a write" in {
      val writes = for {
        partitionSize <- Gen.choose(1, 8)
        maxBatch      <- Gen.choose(1, 12)
        first         <- Gen.choose(1L, 20L)
        count         <- Gen.choose(1, 10)
        sizes         <- Gen.listOfN(count, Gen.choose(1, partitionSize))
      } yield (partitionSize, maxBatch, first, sizes)

      forAll(writes) { case (partitionSize, maxBatch, first, sizes) =>
        val driver       = new FakeCqlSession()
        val overrides    = s"journal { target-partition-size = $partitionSize, max-message-batch-size = $maxBatch }"
        val atomicWrites = TestWrites.ofSizes(sizes, first)
        await(writer(driver, overrides).write(atomicWrites))

        val batches = eventRequests(driver).map(column[Long](_, "sequence_nr"))
        batches.flatten shouldBe (first until first + sizes.sum)
        eventRequests(driver).foreach { request =>
          val numbers    = column[Long](request, "sequence_nr")
          val partitions = column[Long](request, "partition_nr").distinct
          partitions shouldBe List(partitionNr(numbers.last, partitionSize))
          partitionNr(numbers.head, partitionSize) should be >= (partitions.head - 1)
        }
        atomicWrites.map(_.events.map(_.sequenceNr)).foreach { write =>
          batches.count(batch => write.exists(batch.contains)) shouldBe 1
        }
      }
    }

    "accept a write that is larger than a partition, if it fits in two" in {
      val driver = new FakeCqlSession()
      await(writer(driver, "journal.target-partition-size = 3").write(TestWrites.ofSizes(List(6))))
      eventRequests(driver).map(column[Long](_, "partition_nr")) shouldBe List(List.fill(6)(1L))
    }

    "refuse a write that needs three partitions" in {
      // Later reads could miss events that are not in the partition of their sequence number or in the next one.
      val driver = new FakeCqlSession()
      val result =
        writer(driver, "journal.target-partition-size = 3").write(TestWrites.ofSizes(List(5), firstSequenceNr = 3))
      val failure = the[IllegalArgumentException] thrownBy await(result)
      failure.getMessage should include("span 3 partitions")
      driver.requests shouldBe Nil
    }

    "send a batch after the previous one has been written" in {
      val answers = new ConcurrentLinkedQueue[Promise[AsyncResultSet]](List.fill(2)(Promise[AsyncResultSet]()).asJava)
      val sent    = answers.asScala.toList
      val driver  = new FakeCqlSession(_ => answers.poll().future)
      val result  = writer(driver, "journal.max-message-batch-size = 2").write(TestWrites.ofSizes(List(2, 2), 5))
      driver.requests.map(column[Long](_, "sequence_nr")) shouldBe List(List(5, 6))
      sent.head.success(FakeDb.pages(Nil))
      driver.requests.map(column[Long](_, "sequence_nr")) shouldBe List(List(5, 6), List(7, 8))
      result.isCompleted shouldBe false
      sent(1).success(FakeDb.pages(Nil))
      await(result)
    }

    "not send the next batch after a failure, because that would leave a gap" in {
      val failure = new RuntimeException("write timeout")
      val driver  = new FakeCqlSession(_ => Future.failed(failure))
      val result  = writer(driver, "journal.max-message-batch-size = 2").write(TestWrites.ofSizes(List(2, 2), 5))
      result.failed.value.get.get shouldBe failure
      driver.requests should have size 1
    }

    "write several events as an unlogged batch, and a single one without a batch" in {
      val driver = new FakeCqlSession()
      await(writer(driver, "write-profile = my-profile").write(TestWrites.ofSizes(List(3), 5)))
      await(writer(driver, "write-profile = my-profile").write(TestWrites.ofSizes(List(1), 8)))
      driver.requests.map(_.batch) shouldBe List(Some(BatchType.UNLOGGED), None)
      driver.requests.map(_.profile) shouldBe List.fill(2)(Some("my-profile"))
    }

    "leave the columns of tags and metadata unset when an event has none, because null writes a tombstone" in {
      val driver = new FakeCqlSession()
      await(writer(driver).write(TestWrites.ofSizes(List(1), 5)))
      val written = driver.statements.map(_.columns.keySet).reduce(_ ++ _)
      written should contain("event")
      written should contain noneOf ("tags", "meta", "meta_ser_id", "meta_ser_manifest")
    }
  }

  "The first event of a persistence id" must {

    "be written after the persistence id has been registered" in {
      val registered = Promise[AsyncResultSet]()
      val driver     =
        new FakeCqlSession(request =>
          if (isRegistration(request)) registered.future else Future.successful(FakeDb.pages(Nil))
        )
      val result = writer(driver, "write-profile = my-profile").write(TestWrites.ofSizes(List(1, 1)))
      driver.requests.map(_.statements.map(_.values)) shouldBe List(List(List("p")))
      driver.requests.map(_.profile) shouldBe List(Some("my-profile"))
      registered.success(FakeDb.pages(Nil))
      await(result)
      eventRequests(driver).flatMap(column[Long](_, "sequence_nr")) shouldBe List(1, 2)
    }

    "not be written when the registration fails" in {
      val failure = new RuntimeException("write timeout")
      val driver  = new FakeCqlSession(_ => Future.failed(failure))
      writer(driver).write(TestWrites.ofSizes(List(1))).failed.value.get.get shouldBe failure
      eventRequests(driver) shouldBe Nil
    }

    "not be registered when that is switched off" in {
      val driver = new FakeCqlSession()
      await(writer(driver, "journal.support-all-persistence-ids = off").write(TestWrites.ofSizes(List(1))))
      driver.requests.filter(isRegistration) shouldBe Nil
      eventRequests(driver) should have size 1
    }
  }

  "Later events" must {
    "not register the persistence id again" in {
      val driver = new FakeCqlSession()
      await(writer(driver).write(TestWrites.ofSizes(List(1, 2), firstSequenceNr = 2)))
      driver.requests.filter(isRegistration) shouldBe Nil
    }
  }
}
