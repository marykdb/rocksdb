// Copyright (c) Meta Platforms, Inc. and affiliates.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

public final class MarykJniSmoke {
  public static void main(final String[] args) throws Exception {
    RocksDB.loadLibrary();
    if (!args[0].equals(RocksDB.rocksdbVersion().toString())) {
      throw new AssertionError("Unexpected RocksDB version " + RocksDB.rocksdbVersion());
    }

    final Path path = Files.createTempDirectory("rocksdb-jni");
    final byte[] key = {1, 2, 3};
    final byte[] value = {4, 5, 6};
    try (Options options = new Options().setCreateIfMissing(true)) {
      try (RocksDB db = RocksDB.open(options, path.toString())) {
        db.put(key, value);
      }
      try (RocksDB db = RocksDB.open(options, path.toString())) {
        if (!Arrays.equals(value, db.get(key))) {
          throw new AssertionError("RocksDB value did not survive reopening");
        }
      }
      RocksDB.destroyDB(path.toString(), options);
    } finally {
      Files.deleteIfExists(path);
    }
  }
}
