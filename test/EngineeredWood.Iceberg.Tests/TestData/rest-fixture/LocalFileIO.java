// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

package ew.fixture;

import java.io.File;
import java.net.URI;
import org.apache.iceberg.Files;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;

/**
 * A local FileIO for the REST fixture: plain java.io, no Hadoop. The fixture's default HadoopFileIO needs winutils on
 * Windows, which CI runners do not have. Test-only: it changes nothing a client sees, and keeps each location string
 * exactly as the caller gave it.
 */
public class LocalFileIO implements FileIO {
  static File toFile(String location) {
    return location.startsWith("file:") ? new File(URI.create(location)) : new File(location);
  }

  @Override public InputFile newInputFile(String location) {
    InputFile in = Files.localInput(toFile(location));
    return new InputFile() {
      public long getLength() { return in.getLength(); }
      public SeekableInputStream newStream() { return in.newStream(); }
      public String location() { return location; }
      public boolean exists() { return in.exists(); }
    };
  }

  @Override public OutputFile newOutputFile(String location) {
    File f = toFile(location);
    OutputFile out = Files.localOutput(f);
    return new OutputFile() {
      public PositionOutputStream create() { f.getParentFile().mkdirs(); return out.create(); }
      public PositionOutputStream createOrOverwrite() { f.getParentFile().mkdirs(); return out.createOrOverwrite(); }
      public String location() { return location; }
      public InputFile toInputFile() { return newInputFile(location); }
    };
  }

  @Override public void deleteFile(String location) {
    File f = toFile(location);
    if (f.exists() && !f.delete()) throw new java.io.UncheckedIOException(new java.io.IOException("Failed to delete " + location));
  }
}
