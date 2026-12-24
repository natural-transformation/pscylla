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

package com.naturaltransformation.pekko.scylladb.session

import java.util.concurrent.{CompletableFuture, CompletionStage, Executor}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.config.DefaultDriverOption
import com.typesafe.config.{Config, ConfigFactory}

import com.naturaltransformation.pekko.scylladb.TestSettings
import com.naturaltransformation.pekko.scylladb.session.javadsl.AbstractCqlSessionProvider

import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem}
import org.apache.pekko.testkit.TestKit

import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

object CqlSessionProviderSpec {

  val driver = new FakeCqlSession()

  // Applications configure the name of such a class.

  class WithSystemAndConfig(val system: ActorSystem, val config: Config) extends CqlSessionProvider {
    override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = Future.successful(driver.session)
  }

  class WithSystem(val system: ActorSystem) extends CqlSessionProvider {
    override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = Future.successful(driver.session)
  }

  class WithoutParameters extends CqlSessionProvider {
    override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = Future.successful(driver.session)
  }

  /** All three constructors. The one with the most parameters must win. */
  class WithEveryConstructor(val parameters: Int) extends CqlSessionProvider {
    def this(system: ActorSystem, config: Config) = this(List(system, config).size)
    def this(system: ActorSystem) = this(List(system).size)
    def this() = this(0)
    override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = Future.successful(driver.session)
  }

  class WithOtherParameters(val name: String) extends CqlSessionProvider {
    override def connect()(implicit ec: ExecutionContext): Future[CqlSession] = Future.successful(driver.session)
  }

  class Failing(system: ActorSystem, config: Config) extends WithSystemAndConfig(system, config) {
    throw new IllegalStateException("no secrets found")
  }

  class NotAProvider

  /** Like a provider that is written in Java. */
  class JavaProvider extends AbstractCqlSessionProvider {
    override def connect(executor: Executor): CompletionStage[CqlSession] =
      CompletableFuture.supplyAsync(() => driver.session, executor)
  }

  private val config = ConfigFactory.parseString("""
    other-driver {
      basic.contact-points = ["other-cluster:9042"]
      profiles.pekko-persistence-scylladb-profile.basic.request.consistency = LOCAL_QUORUM
    }
    datastax-java-driver.basic.session-name = from-the-default-section
  """)
}

class CqlSessionProviderSpec
    extends TestKit(
      ActorSystem("CqlSessionProviderSpec", CqlSessionProviderSpec.config.withFallback(ConfigFactory.load()))
    )
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {
  import CqlSessionProviderSpec._

  override protected def afterAll(): Unit = shutdown(system)

  private def provider(className: String): CqlSessionProvider =
    CqlSessionProvider(
      system.asInstanceOf[ExtendedActorSystem],
      TestSettings.config(s"""session-provider = "$className", my-setting = 5""")
    )

  private def failure(className: String): IllegalArgumentException =
    the[IllegalArgumentException] thrownBy provider(className)

  "The session provider" must {

    "be the one that uses the configuration of the driver by default" in {
      val created = CqlSessionProvider(system.asInstanceOf[ExtendedActorSystem], TestSettings.config())
      created shouldBe a[DefaultSessionProvider]
    }

    "get the actor system and the section of the plugin" in {
      provider(classOf[WithSystemAndConfig].getName) match {
        case created: WithSystemAndConfig =>
          created.system shouldBe system
          created.config.getInt("my-setting") shouldBe 5
        case other => fail(other.toString)
      }
    }

    "get only the actor system if it has no parameter for the configuration" in {
      provider(classOf[WithSystem].getName) match {
        case created: WithSystem => created.system shouldBe system
        case other               => fail(other.toString)
      }
    }

    "be created without parameters if it has none" in {
      provider(classOf[WithoutParameters].getName) shouldBe a[WithoutParameters]
    }

    "be created with as many parameters as possible" in {
      provider(classOf[WithEveryConstructor].getName) match {
        case created: WithEveryConstructor => created.parameters shouldBe 2
        case other                         => fail(other.toString)
      }
    }

    "be rejected when it can't be created, with the name of the class and the reason" in {
      val missing = failure("com.example.Missing")
      missing.getMessage should include("[com.example.Missing]")
      missing.getCause shouldBe a[ClassNotFoundException]

      val otherParameters = classOf[WithOtherParameters].getName
      failure(otherParameters).getMessage should include(s"[$otherParameters]")
      failure(otherParameters).getCause shouldBe a[NoSuchMethodException]

      failure(classOf[NotAProvider].getName).getCause shouldBe a[ClassCastException]
    }

    "be rejected when its constructor fails, and not be tried with fewer parameters" in {
      val cause = failure(classOf[Failing].getName).getCause
      cause shouldBe an[IllegalStateException]
      cause.getMessage shouldBe "no secrets found"
    }

    "be able to use Java types" in {
      val connecting = provider(classOf[JavaProvider].getName).connect()(system.dispatcher)
      Await.result(connecting, 30.seconds) should be theSameInstanceAs driver.session
    }
  }

  "The configuration of the driver" must {

    "be the default section" in {
      val config = CqlSessionProvider.driverConfig(system, TestSettings.config())
      config.getString("basic.session-name") shouldBe "from-the-default-section"
      config shouldBe system.settings.config.getConfig("datastax-java-driver")
    }

    "be another section, and the default one for everything that is not in there" in {
      val config =
        CqlSessionProvider.driverConfig(system, TestSettings.config("datastax-java-driver-config = other-driver"))
      config.getStringList("basic.contact-points").get(0) shouldBe "other-cluster:9042"
      config.getString("basic.session-name") shouldBe "from-the-default-section"
      val profiles = config.getConfig("profiles")
      profiles.getString("pekko-persistence-scylladb-profile.basic.request.consistency") shouldBe "LOCAL_QUORUM"
      profiles.getString("pekko-persistence-scylladb-snapshot-profile.basic.request.consistency") shouldBe "QUORUM"
    }

    "have the profiles of the journal and the snapshot store" in {
      val loader   = new DriverConfigLoaderFromConfig(CqlSessionProvider.driverConfig(system, TestSettings.config()))
      val settings = TestSettings()(system)
      val driver   = loader.getInitialConfig

      def speculativeExecution(name: String): (String, Int) =
        driver.getProfile(name).getString(DefaultDriverOption.SPECULATIVE_EXECUTION_POLICY_CLASS) ->
          driver.getProfile(name).getInt(DefaultDriverOption.SPECULATIVE_EXECUTION_MAX)

      // Recovery must find every event that has been acknowledged. So reads and writes need a quorum.
      val journal = List(
        settings.journalSettings.readProfile,
        settings.journalSettings.writeProfile,
        settings.querySettings.readProfile
      )
      journal.foreach { name =>
        driver.getProfile(name).getString(DefaultDriverOption.REQUEST_CONSISTENCY) shouldBe "QUORUM"
        driver.getProfile(name).getBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE) shouldBe true
        // One node that hangs must not stop everything.
        speculativeExecution(name) shouldBe ("ConstantSpeculativeExecutionPolicy" -> 2)
      }
      List(settings.snapshotSettings.readProfile, settings.snapshotSettings.writeProfile).foreach { name =>
        driver.getProfile(name).getString(DefaultDriverOption.REQUEST_CONSISTENCY) shouldBe "QUORUM"
        driver.getProfile(name).getBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE) shouldBe true
        speculativeExecution(name) shouldBe ("ConstantSpeculativeExecutionPolicy" -> 2)
      }
    }
  }
}
