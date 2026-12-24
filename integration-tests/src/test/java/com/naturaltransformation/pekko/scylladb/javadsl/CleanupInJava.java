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

package com.naturaltransformation.pekko.scylladb.javadsl;

import static com.naturaltransformation.pekko.scylladb.javadsl.Check.await;
import static com.naturaltransformation.pekko.scylladb.javadsl.Check.equal;

import com.naturaltransformation.pekko.scylladb.cleanup.CleanupSettings;
import com.naturaltransformation.pekko.scylladb.cleanup.javadsl.Cleanup;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.apache.pekko.Done;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.persistence.SnapshotMetadata;

/** Uses the cleanup tool as an application in Java does. JavaDslSpec looks what is left. */
public final class CleanupInJava {

  private final ActorSystem system;
  private final Cleanup cleanup;

  public CleanupInJava(ActorSystem system) {
    Config config =
        ConfigFactory.parseString("dry-run = off, operation-timeout = 60s")
            .withFallback(
                system.settings().config().getConfig("pekko.persistence.scylladb.cleanup"));
    this.system = system;
    this.cleanup = new Cleanup(system, new CleanupSettings(config));
  }

  private static void done(CompletionStage<Done> stage) throws Exception {
    equal(Done.getInstance(), await(stage));
  }

  /** The settings of the actor system are used, which means that it is a dry run. */
  public void dryRun(String persistenceId) throws Exception {
    done(new Cleanup(system).deleteAll(persistenceId, true));
    // The path is for applications with several plugins.
    done(new Cleanup(system, "pekko.persistence.scylladb").deleteAll(persistenceId, true));
  }

  public Optional<SnapshotMetadata> deleteBeforeSnapshot(String persistenceId, int snapshotsToKeep)
      throws Exception {
    return await(cleanup.deleteBeforeSnapshot(persistenceId, snapshotsToKeep));
  }

  public Optional<SnapshotMetadata> deleteBeforeSnapshot(
      String persistenceId, int snapshotsToKeep, long keepAfter) throws Exception {
    return await(cleanup.deleteBeforeSnapshot(persistenceId, snapshotsToKeep, keepAfter));
  }

  public void deleteAllSnapshots(String persistenceId) throws Exception {
    done(cleanup.deleteAllSnapshots(persistenceId));
  }

  public void deleteAllSnapshots(List<String> persistenceIds) throws Exception {
    done(cleanup.deleteAllSnapshots(persistenceIds));
  }

  public void deleteEventsTo(String persistenceId, long toSequenceNr) throws Exception {
    done(cleanup.deleteEventsTo(persistenceId, toSequenceNr));
  }

  public void deleteAllEvents(String persistenceId, boolean neverUseAgain) throws Exception {
    done(cleanup.deleteAllEvents(persistenceId, neverUseAgain));
  }

  public void deleteAllEvents(List<String> persistenceIds, boolean neverUseAgain)
      throws Exception {
    done(cleanup.deleteAllEvents(persistenceIds, neverUseAgain));
  }

  public void deleteAllTaggedEvents(String persistenceId) throws Exception {
    done(cleanup.deleteAllTaggedEvents(persistenceId));
  }

  public void deleteAllTaggedEvents(List<String> persistenceIds) throws Exception {
    done(cleanup.deleteAllTaggedEvents(persistenceIds));
  }

  public void cleanupBeforeSnapshot(String persistenceId, int snapshotsToKeep) throws Exception {
    done(cleanup.cleanupBeforeSnapshot(persistenceId, snapshotsToKeep));
  }

  public void cleanupBeforeSnapshot(String persistenceId, int snapshotsToKeep, long keepAfter)
      throws Exception {
    done(cleanup.cleanupBeforeSnapshot(persistenceId, snapshotsToKeep, keepAfter));
  }

  public void cleanupBeforeSnapshot(List<String> persistenceIds, int snapshotsToKeep)
      throws Exception {
    done(cleanup.cleanupBeforeSnapshot(persistenceIds, snapshotsToKeep));
  }

  public void cleanupBeforeSnapshot(
      List<String> persistenceIds, int snapshotsToKeep, long keepAfter) throws Exception {
    done(cleanup.cleanupBeforeSnapshot(persistenceIds, snapshotsToKeep, keepAfter));
  }

  public void deleteAll(String persistenceId, boolean neverUseAgain) throws Exception {
    done(cleanup.deleteAll(persistenceId, neverUseAgain));
  }

  public void deleteAll(List<String> persistenceIds, boolean neverUseAgain) throws Exception {
    done(cleanup.deleteAll(persistenceIds, neverUseAgain));
  }
}
