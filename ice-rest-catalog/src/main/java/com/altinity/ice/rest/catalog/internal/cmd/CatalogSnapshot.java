/*
 * Copyright (c) 2025 Altinity Inc and/or its affiliates. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.altinity.ice.rest.catalog.internal.cmd;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

/**
 * Portable JSON snapshot of etcd catalog registry keys ({@code n/}, {@code t/} and {@code v/}).
 *
 * <p>{@code views} is omitted when there are none, so snapshots of catalogs without views stay
 * readable by older releases.
 */
public record CatalogSnapshot(
    int version,
    @JsonProperty("catalog_name") String catalogName,
    @JsonProperty("exported_at") String exportedAt,
    List<NamespaceEntry> namespaces,
    List<TableEntry> tables,
    @JsonInclude(JsonInclude.Include.NON_EMPTY) List<ViewEntry> views) {

  public static final int CURRENT_VERSION = 1;

  public record NamespaceEntry(String key, Map<String, String> value) {}

  public record TableEntry(String key, Map<String, String> value) {}

  public record ViewEntry(String key, Map<String, String> value) {}

  public CatalogSnapshot(
      int version,
      String catalogName,
      String exportedAt,
      List<NamespaceEntry> namespaces,
      List<TableEntry> tables) {
    this(version, catalogName, exportedAt, namespaces, tables, null);
  }
}
