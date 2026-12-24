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

import com.datastax.oss.driver.api.core.CqlSession;
import com.naturaltransformation.pekko.scylladb.session.DriverConfigLoaderFromConfig;
import com.naturaltransformation.pekko.scylladb.session.javadsl.AbstractCqlSessionProvider;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigValueFactory;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import org.apache.pekko.actor.ActorSystem;

/** A session provider in Java. The session has a name, to show where it comes from. */
public final class SessionProviderInJava extends AbstractCqlSessionProvider {

  public static final String SESSION_NAME = "opened-in-java";

  private final Config driverConfig;

  /**
   * @param config the configuration of the plugin
   */
  public SessionProviderInJava(ActorSystem system, Config config) {
    this.driverConfig =
        system
            .settings()
            .config()
            .getConfig(config.getString("datastax-java-driver-config"))
            .withValue("basic.session-name", ConfigValueFactory.fromAnyRef(SESSION_NAME));
  }

  @Override
  public CompletionStage<CqlSession> connect(Executor executor) {
    // The executor is for callbacks.
    return CqlSession.builder()
        .withConfigLoader(new DriverConfigLoaderFromConfig(driverConfig))
        .buildAsync()
        .thenApplyAsync(session -> session, executor);
  }
}
