/*
 * Copyright (c) 2025 Altinity Inc and/or its affiliates. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.altinity.ice.cli.internal.cmd;

import java.io.IOException;
import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.view.ViewBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class CreateView {

  private static final Logger logger = LoggerFactory.getLogger(CreateView.class);

  private CreateView() {}

  public enum Mode {
    /** Fail if the view already exists. */
    CREATE,
    /** Do nothing if the view already exists. */
    CREATE_IF_NOT_EXISTS,
    /** Create the view, or add a new version to it if it already exists. */
    CREATE_OR_REPLACE
  }

  public static void run(
      RESTCatalog catalog,
      TableIdentifier name,
      Schema schema,
      String dialect,
      String sql,
      Namespace defaultNamespace,
      String location,
      Map<String, String> properties,
      Mode mode)
      throws IOException {
    if (mode == Mode.CREATE_IF_NOT_EXISTS && catalog.viewExists(name)) {
      logger.info("View {} already exists", name);
      return;
    }
    ViewBuilder builder =
        catalog
            .buildView(name)
            .withSchema(schema)
            .withQuery(dialect, sql)
            .withDefaultNamespace(defaultNamespace != null ? defaultNamespace : name.namespace());
    if (location != null && !location.isEmpty()) {
      builder = builder.withLocation(location);
    }
    if (properties != null && !properties.isEmpty()) {
      builder = builder.withProperties(properties);
    }
    try {
      if (mode == Mode.CREATE_OR_REPLACE) {
        builder.createOrReplace();
      } else {
        builder.create();
      }
    } catch (AlreadyExistsException e) {
      if (mode != Mode.CREATE_IF_NOT_EXISTS) {
        throw e;
      }
      logger.info("View {} already exists", name);
    }
  }
}
