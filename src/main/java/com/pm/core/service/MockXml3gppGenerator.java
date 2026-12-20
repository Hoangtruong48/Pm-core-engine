package com.pm.core.service;

import java.io.IOException;
import java.time.Instant;

public interface MockXml3gppGenerator {

    byte[] generate(String stationId, int fileIndex, int recordsPerFile, boolean gzip, Instant ropEndTimeUtc)
            throws IOException;
}
