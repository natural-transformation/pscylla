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

import com.naturaltransformation.pekko.scylladb.reconciler.ReconciliationSettings;
import com.naturaltransformation.pekko.scylladb.reconciler.javadsl.Reconciliation;
import java.util.List;
import java.util.Set;
import org.apache.pekko.Done;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.stream.javadsl.Sink;

/** Uses the reconciliation tool as an application in Java does. */
public final class ReconciliationInJava {

  private final ActorSystem system;
  private final Reconciliation reconciliation;

  public ReconciliationInJava(ActorSystem system) {
    this.system = system;
    this.reconciliation = new Reconciliation(system);
  }

  public Set<String> tagsOf(String persistenceId) throws Exception {
    // The settings can also be given.
    ReconciliationSettings settings =
        new ReconciliationSettings(
            system.settings().config().getConfig("pekko.persistence.scylladb.reconciler"));
    return await(new Reconciliation(system, settings).tagsForPersistenceId(persistenceId));
  }

  public List<String> allTags() throws Exception {
    return await(reconciliation.allTags().runWith(Sink.seq(), system));
  }

  public void deleteTagView(Set<String> persistenceIds, String tag) throws Exception {
    equal(
        Done.getInstance(),
        await(reconciliation.deleteTagViewForPersistenceIds(persistenceIds, tag)));
  }

  public void rebuildTagView(String persistenceId) throws Exception {
    equal(Done.getInstance(), await(reconciliation.rebuildTagViewForPersistenceIds(persistenceId)));
  }

  public void truncateTagView() throws Exception {
    equal(Done.getInstance(), await(reconciliation.truncateTagView()));
  }

  public void rebuildAllPersistenceIds() throws Exception {
    // The path is for applications with several plugins.
    Reconciliation ofPlugin = new Reconciliation(system, "pekko.persistence.scylladb");
    equal(Done.getInstance(), await(ofPlugin.rebuildAllPersistenceIds()));
  }
}
