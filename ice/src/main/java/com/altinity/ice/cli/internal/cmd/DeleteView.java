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
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class DeleteView {

  private static final Logger logger = LoggerFactory.getLogger(DeleteView.class);

  private DeleteView() {}

  public static void run(RESTCatalog catalog, TableIdentifier name, boolean ignoreNotFound)
      throws IOException {
    if (!catalog.dropView(name)) {
      if (!ignoreNotFound) {
        throw new NoSuchViewException("View %s not found", name);
      }
      logger.warn("View {} not found", name);
    }
  }
}
