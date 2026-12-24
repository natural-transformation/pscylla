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

import com.naturaltransformation.pekko.scylladb.journal.FakeJournalTables.partitionsOf
import com.naturaltransformation.pekko.scylladb.journal.Partitions.partitionNr

import org.scalacheck.{Gen, Shrink}
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

class PartitionsSpec extends AnyWordSpec with Matchers with ScalaCheckPropertyChecks {

  implicit override val generatorDrivenConfig: PropertyCheckConfiguration =
    PropertyCheckConfiguration(minSuccessful = 3000)

  // Smaller values are not always valid ones, so don't look for them after a failure.
  private implicit def noShrink[T]: Shrink[T] = Shrink.shrinkAny

  // Nothing here waits, so every future is completed as soon as we have it.
  private implicit val ec: ExecutionContext = ExecutionContext.parasitic

  /**
   * The messages table of one persistence id, and a search in it.
   *
   * @param partitions where the events are. The first one has sequence number 1.
   * @param deletedTo the events up to this one have been deleted
   * @param from where the search starts
   */
  private case class Search(partitionSize: Long, partitions: Vector[Long], deletedTo: Long, from: Long) {

    def highestUsed: Long = partitions.size

    def found: Long           = result._1
    def lookups: Vector[Long] = result._2

    /** The result of the search, and the partitions that it has looked at. */
    private lazy val result: (Long, Vector[Long]) = {
      var asked = Vector.empty[Long]
      val found = Partitions.highestSequenceNr(from, partitionSize) { (partition, floor) =>
        asked :+= partition
        val rows = (1L to highestUsed).filter(nr => nr > deletedTo && partitions((nr - 1).toInt) == partition)
        Future.successful(rows.filter(_ > floor).lastOption)
      }
      (found.value.get.get, asked)
    }
  }

  /** Any sequence number that has been used, or 0. The first and the last one are more interesting than others. */
  private def used(highest: Long): Gen[Long] = Gen.oneOf(Gen.const(0L), Gen.const(highest), Gen.choose(0L, highest))

  /**
   * Runs a test with many searches.
   *
   * It only generates plain values. ScalaTest ends the whole test run when it can't serialize those of a failed test.
   *
   * @param maxWrite the size of the largest write for a partition size
   */
  private def forAllSearches(maxWrite: Int => Int)(test: Search => Assertion): Assertion = {
    val scenarios = for {
      partitionSize <- Gen.choose(1, 6)
      count         <- Gen.choose(0, 12)
      sizes         <- Gen.listOfN(count, Gen.choose(1, maxWrite(partitionSize)))
      highest        = partitionsOf(sizes, partitionSize).size
      deletedTo     <- used(highest)
      from          <- used(highest)
    } yield (partitionSize, sizes, deletedTo, from)

    forAll(scenarios) { case (partitionSize, sizes, deletedTo, from) =>
      test(Search(partitionSize, partitionsOf(sizes, partitionSize), deletedTo, math.max(from, deletedTo)))
    }
  }

  "The partition of a sequence number" must {
    "change after every `partitionSize` events" in {
      (1L to 7L).map(partitionNr(_, partitionSize = 3)) shouldBe List(0, 0, 0, 1, 1, 1, 2)
      (1L to 3L).map(partitionNr(_, partitionSize = 1)) shouldBe List(0, 1, 2)
    }
  }

  "The highest sequence number" must {

    // A write that is larger than a partition leaves an empty partition behind. Only such writes make it necessary to
    // look further than the next partition.
    "be found for all writes that the journal accepts" in {
      forAllSearches(maxWrite = 2 * _) { search =>
        search.found shouldBe search.highestUsed
      }
    }

    "be found without looking at a partition twice, or at more than two after the last one" in {
      forAllSearches(maxWrite = 2 * _) { search =>
        val first = if (search.from == 0) 0L else partitionNr(search.from, search.partitionSize)
        search.lookups shouldBe (first until first + search.lookups.size)
        search.lookups.last should be <= search.partitions.lastOption.getOrElse(0L) + 2
      }
    }

    "need few lookups when no write is larger than a partition" in {
      forAllSearches(maxWrite = identity) { search =>
        search.lookups.size should be <= search.partitions.distinct.size + 3
      }
    }

    "need two lookups for a new persistence id" in {
      val search = Search(partitionSize = 10, partitions = Vector.empty, deletedTo = 0, from = 0)
      search.found shouldBe 0
      search.lookups shouldBe List(0, 1)
    }

    "be the start of the search when all events have been deleted" in {
      // Events 7 to 10 are one write. They are in partition 3, and partition 2 is empty.
      val search = Search(partitionSize = 3, partitionsOf(List(3, 3, 4), 3), deletedTo = 10, from = 10)
      search.partitions.distinct shouldBe List(0, 1, 3)
      search.found shouldBe 10
    }

    "be found after an empty partition that follows deleted events" in {
      val search = Search(partitionSize = 3, partitionsOf(List(3, 3, 4), 3), deletedTo = 6, from = 6)
      search.found shouldBe 10
      search.lookups shouldBe List(1, 2, 3, 4, 5)
    }

    "fail when a lookup fails" in {
      val failure = new RuntimeException("no replicas")
      val result  = Partitions.highestSequenceNr(from = 5, partitionSize = 3) {
        case (1, _) => Future.successful(Some(6L))
        case _      => Future.failed(failure)
      }
      result.failed.value.get.get shouldBe failure
    }
  }

  "A group of writes" must {

    val sizes = Gen.choose(0, 12).flatMap(Gen.listOfN(_, Gen.choose(1, 9)))

    "keep the order, and never split a write" in {
      forAll(sizes, Gen.choose(1, 10)) { (sizes, maxSize) =>
        val writes = TestWrites.ofSizes(sizes)
        Partitions.group(writes, maxSize).flatten shouldBe writes
      }
    }

    "not have more events than allowed, unless it is a single write" in {
      forAll(sizes, Gen.choose(1, 10)) { (sizes, maxSize) =>
        val groups = Partitions.group(TestWrites.ofSizes(sizes), maxSize)
        groups.filter(_.size != 1).foreach(_.map(_.events.size).sum should be <= maxSize)
        groups should not contain Nil
      }
    }

    "take as many writes as possible" in {
      forAll(sizes, Gen.choose(1, 10)) { (sizes, maxSize) =>
        val groups = Partitions.group(TestWrites.ofSizes(sizes), maxSize).map(_.map(_.events.size))
        groups.zip(groups.drop(1)).foreach { case (group, next) => group.sum + next.head should be > maxSize }
      }
    }
  }
}
